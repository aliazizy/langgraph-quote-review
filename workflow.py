"""Real LangGraph execution; deterministic synthetic policy by default.

No authentication or public server is provided. Actor is trusted application
context, never model output. The model may propose only an allowed read tool.
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
import threading
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Literal, TypedDict

from langgraph.checkpoint.sqlite import SqliteSaver
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, RetryPolicy, interrupt
from pydantic import BaseModel, ConfigDict, Field


class Forbidden(PermissionError):
    pass


class Conflict(ValueError):
    pass


class TransientProviderError(RuntimeError):
    pass


@dataclass(frozen=True)
class Actor:
    user: str
    tenant: str
    permissions: tuple[str, ...] = ("read_rates", "approve_quotes")


class Trip(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    destination: Literal["London", "Paris", "Rome"]
    adults: int = Field(ge=1, le=100)
    nights: int = Field(ge=1, le=30)


class ToolProposal(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    tool: Literal["lookup_rate"]
    destination: Literal["London", "Paris", "Rome"]


class Decision(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    decision: Literal["approve", "reject"]
    digest: str


class QuoteState(TypedDict, total=False):
    request: dict
    revision: int
    proposal: dict
    rate: int
    quote: dict
    digest: str
    decision: str
    status: str
    trace: list[dict]


class SyntheticPolicy:
    """Scripted model replacement; enables offline orchestration evaluations."""
    def __init__(self, failures: int = 0, proposal: dict | None = None):
        self.failures = failures
        self.proposal = proposal
        self.calls = 0

    def propose(self, request: dict) -> dict:
        self.calls += 1
        if self.calls <= self.failures:
            raise TransientProviderError("Synthetic provider unavailable")
        return self.proposal if self.proposal is not None else {
            "tool": "lookup_rate", "destination": request["destination"]
        }


# Entirely fictional, in pence. One room per adult; no tax, transport or booking.
RATES = {"demo-a": {"London": 12500, "Paris": 14500},
         "demo-b": {"London": 9900, "Rome": 11500}}


def digest(value: dict) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


class Workflow:
    def __init__(self, database: str | Path, policy=None):
        self.database = str(database)
        self.policy = policy if policy is not None else SyntheticPolicy()
        self.lock = threading.RLock()
        self.app = sqlite3.connect(self.database, check_same_thread=False, timeout=30)
        self.checkpoints = sqlite3.connect(self.database, check_same_thread=False, timeout=30)
        self.app.execute("PRAGMA journal_mode=WAL")
        self.app.executescript("""
            CREATE TABLE IF NOT EXISTS owners (
                thread TEXT PRIMARY KEY, tenant TEXT NOT NULL, user TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS approved_quotes (
                thread TEXT PRIMARY KEY, digest TEXT NOT NULL, payload TEXT NOT NULL);
        """)
        self.saver = SqliteSaver(self.checkpoints)
        builder = StateGraph(QuoteState)
        builder.add_node("validate", self._validate)
        builder.add_node("propose", self._propose, retry_policy=RetryPolicy(
            initial_interval=getattr(self.policy, "retry_interval", 0.001), max_interval=2, backoff_factor=2,
            max_attempts=3, jitter=isinstance(getattr(self.policy, "retry_interval", None), float),
            retry_on=TransientProviderError))
        builder.add_node("lookup", self._lookup)
        builder.add_node("price", self._price)
        builder.add_node("review", self._review)
        builder.add_node("commit", self._commit)
        builder.add_edge(START, "validate")
        for a, b in [("validate", "propose"), ("propose", "lookup"),
                     ("lookup", "price"), ("price", "review")]:
            builder.add_edge(a, b)
        builder.add_conditional_edges("review", lambda s: "commit" if s["decision"] == "approve" else END)
        builder.add_edge("commit", END)
        self.graph = builder.compile(checkpointer=self.saver)

    def close(self):
        self.app.close()
        self.checkpoints.close()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()

    @staticmethod
    def _actor(config) -> Actor:
        return Actor(**config["configurable"]["actor"])

    @staticmethod
    def _permission(actor: Actor, permission: str):
        if permission not in actor.permissions:
            raise Forbidden(f"Missing permission: {permission}")

    def _config(self, actor: Actor, thread: str):
        if not thread or len(thread) > 100:
            raise ValueError("Use a nonempty thread ID of at most 100 characters")
        return {"configurable": {"thread_id": thread, "actor": asdict(actor)}}

    def _owner(self, actor: Actor, thread: str):
        row = self.app.execute("SELECT tenant,user FROM owners WHERE thread=?", (thread,)).fetchone()
        if row != (actor.tenant, actor.user):
            # No distinction between another user's thread and an unknown thread.
            raise Forbidden("Thread is not accessible")

    @staticmethod
    def _event(state, node: str, **fields):
        return [*state.get("trace", []), {"node": node, **fields}]

    def _validate(self, state):
        request = Trip.model_validate(state["request"]).model_dump()
        return {"request": request, "status": "validated", "trace": self._event(state, "validate")}

    def _propose(self, state):
        proposal = ToolProposal.model_validate(self.policy.propose(state["request"]))
        if proposal.destination != state["request"]["destination"]:
            raise Forbidden("Proposal cannot change the confirmed destination")
        return {"proposal": proposal.model_dump(), "trace": self._event(state, "propose", tool=proposal.tool)}

    def _lookup(self, state, config):
        actor = self._actor(config)
        self._permission(actor, "read_rates")
        destination = state["proposal"]["destination"]
        rate = RATES.get(actor.tenant, {}).get(destination)
        if rate is None:
            raise ValueError("No authorized rate; request human clarification")
        return {"rate": rate, "trace": self._event(state, "lookup", tool="lookup_rate", tenant=actor.tenant)}

    def _price(self, state):
        trip = Trip.model_validate(state["request"])
        quote = {"currency": "GBP", "destination": trip.destination,
                 "adults": trip.adults, "nights": trip.nights,
                 "rate_pence": state["rate"],
                 "total_pence": state["rate"] * trip.adults * trip.nights}
        approval_digest = digest({"revision": state["revision"], "quote": quote})
        return {"quote": quote, "digest": approval_digest, "status": "awaiting_review",
                "trace": self._event(state, "price")}

    def _review(self, state, config):
        # No write side effect before interrupt: this node restarts when resumed.
        raw = interrupt({"quote": state["quote"], "revision": state["revision"], "digest": state["digest"]})
        decision = Decision.model_validate(raw)
        if decision.digest != state["digest"]:
            raise Conflict("Approval belongs to a stale quote revision")
        if decision.decision == "approve":
            self._permission(self._actor(config), "approve_quotes")
        return {"decision": decision.decision,
                "status": "approved" if decision.decision == "approve" else "rejected",
                "trace": self._event(state, "review", decision=decision.decision)}

    def _commit(self, state, config):
        actor = self._actor(config)
        self._permission(actor, "approve_quotes")
        thread = config["configurable"]["thread_id"]
        self._owner(actor, thread)
        if state["decision"] != "approve":
            raise Forbidden("Human approval required")
        with self.app:
            row = self.app.execute("SELECT digest FROM approved_quotes WHERE thread=?", (thread,)).fetchone()
            if row and row[0] != state["digest"]:
                raise Conflict("A different quote is already committed")
            self.app.execute("INSERT OR IGNORE INTO approved_quotes VALUES (?,?,?)",
                             (thread, state["digest"], json.dumps(state["quote"], sort_keys=True)))
        return {"status": "committed", "trace": self._event(state, "commit")}

    def start(self, actor: Actor, thread: str, request: dict):
        request = Trip.model_validate(request).model_dump()
        config = self._config(actor, thread)
        with self.lock:
            if self.app.execute("SELECT 1 FROM owners WHERE thread=?", (thread,)).fetchone():
                raise Conflict("Thread already exists")
            with self.app:
                self.app.execute("INSERT INTO owners VALUES (?,?,?)", (thread, actor.tenant, actor.user))
            self.graph.invoke({"request": request, "revision": 1, "trace": []}, config)
            return self.inspect(actor, thread)

    def inspect(self, actor: Actor, thread: str):
        with self.lock:
            self._owner(actor, thread)
            self._permission(actor, "read_rates")
            snapshot = self.graph.get_state(self._config(actor, thread))
            return dict(snapshot.values)

    def revise(self, actor: Actor, thread: str, request: dict):
        request = Trip.model_validate(request).model_dump()
        with self.lock:
            self._owner(actor, thread)
            self._permission(actor, "read_rates")
            if self.app.execute("SELECT 1 FROM approved_quotes WHERE thread=?", (thread,)).fetchone():
                raise Conflict("Committed quotes cannot be edited")
            config = self._config(actor, thread)
            old = self.graph.get_state(config).values
            if old.get("status") != "awaiting_review":
                raise Conflict("Only a quote awaiting review can be revised")
            self.graph.update_state(config, {"request": request, "revision": old["revision"] + 1,
                                            "decision": "", "trace": []}, as_node="validate")
            self.graph.invoke(None, config)
            return self.inspect(actor, thread)

    def decide(self, actor: Actor, thread: str, decision: str, approval_digest: str):
        review = Decision.model_validate({"decision": decision, "digest": approval_digest})
        with self.lock:
            self._owner(actor, thread)
            self._permission(actor, "read_rates")
            if review.decision == "approve":
                self._permission(actor, "approve_quotes")
            row = self.app.execute("SELECT digest,payload FROM approved_quotes WHERE thread=?", (thread,)).fetchone()
            if row:
                if row[0] != review.digest or review.decision != "approve":
                    raise Conflict("Decision conflicts with committed result")
                return {"status": "committed", "quote": json.loads(row[1]), "digest": row[0]}
            config = self._config(actor, thread)
            state = self.graph.get_state(config).values
            if state.get("status") != "awaiting_review":
                raise Conflict("Thread is not awaiting review")
            if state["digest"] != review.digest:
                raise Conflict("Approval belongs to a stale quote revision")
            self.graph.invoke(Command(resume=review.model_dump()), config)
            return self.inspect(actor, thread)

    def committed_count(self, actor: Actor, thread: str) -> int:
        self._owner(actor, thread)
        self._permission(actor, "read_rates")
        return self.app.execute("SELECT count(*) FROM approved_quotes WHERE thread=?", (thread,)).fetchone()[0]
