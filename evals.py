"""Executable synthetic workflow evaluations, not live-model accuracy claims."""
from __future__ import annotations
import os
# The default demo/eval must not emit traces to hosted services.
os.environ["LANGSMITH_TRACING"] = "false"
os.environ["LANGCHAIN_TRACING_V2"] = "false"
import argparse
import json
import tempfile
import time
from pathlib import Path

from pydantic import ValidationError
from workflow import Actor, Conflict, Forbidden, SyntheticPolicy, TransientProviderError, Workflow

A = Actor("alice", "demo-a")
TRIP = {"destination": "London", "adults": 2, "nights": 3}


def raises(kind, action):
    try:
        action()
    except kind:
        return
    raise AssertionError(f"Expected {kind.__name__}")


def scenario(name: str):
    with tempfile.TemporaryDirectory(prefix="langgraph-eval-") as directory:
        path = Path(directory) / "state.sqlite"
        failures = 1 if name == "transient_retry" else 10 if name == "bounded_retry" else 0
        malicious = {"tool": "delete_records", "destination": "London"} if name == "denied_tool" else None
        if name == "denied_tenant_argument":
            malicious = {"tool": "lookup_rate", "destination": "London", "tenant": "demo-b"}
        if name == "destination_change":
            malicious = {"tool": "lookup_rate", "destination": "Paris"}
        policy = SyntheticPolicy(failures=failures, proposal=malicious)
        with Workflow(path, policy) as app:
            if name in {"zero_adults", "negative_nights", "numeric_string", "unknown_field", "unknown_destination"}:
                changes = {"zero_adults": {"adults": 0}, "negative_nights": {"nights": -1},
                           "numeric_string": {"adults": "2"}, "unknown_field": {"approve": True},
                           "unknown_destination": {"destination": "Unlisted"}}[name]
                raises(ValidationError, lambda: app.start(A, "trip", {**TRIP, **changes}))
                assert policy.calls == 0
                return
            if name in {"denied_tool", "denied_tenant_argument"}:
                raises(ValidationError, lambda: app.start(A, "trip", TRIP))
                assert app.committed_count(A, "trip") == 0
                return
            if name == "destination_change":
                raises(Forbidden, lambda: app.start(A, "trip", TRIP))
                return
            if name == "missing_rate":
                raises(ValueError, lambda: app.start(A, "trip", {**TRIP, "destination": "Rome"}))
                return
            if name == "bounded_retry":
                raises(TransientProviderError, lambda: app.start(A, "trip", TRIP))
                assert policy.calls == 3 and app.committed_count(A, "trip") == 0
                return
            if name == "read_permission":
                actor = Actor(A.user, A.tenant, ())
                raises(Forbidden, lambda: app.start(actor, "trip", TRIP))
                return
            state = app.start(A, "trip", TRIP)
            assert state["quote"]["total_pence"] == 75000
            assert state["status"] == "awaiting_review"
            if name == "correct_quote":
                assert state["quote"]["rate_pence"] == 12500
            elif name == "no_write_before_approval":
                assert app.committed_count(A, "trip") == 0
            elif name == "node_trace":
                assert [x["node"] for x in state["trace"]] == ["validate", "propose", "lookup", "price"]
            elif name == "transient_retry":
                assert policy.calls == 2
            elif name == "unknown_thread":
                raises(Forbidden, lambda: app.inspect(A, "unknown"))
            elif name == "cross_user":
                raises(Forbidden, lambda: app.inspect(Actor("bob", A.tenant), "trip"))
            elif name == "cross_tenant":
                raises(Forbidden, lambda: app.inspect(Actor(A.user, "demo-b"), "trip"))
            elif name == "revoked_read":
                raises(Forbidden, lambda: app.inspect(Actor(A.user, A.tenant, ()), "trip"))
            elif name == "tenant_specific_rate":
                second = app.start(Actor("bob", "demo-b"), "other", TRIP)
                assert second["quote"]["total_pence"] == 59400
            elif name == "reject":
                result = app.decide(A, "trip", "reject", state["digest"])
                assert result["status"] == "rejected" and app.committed_count(A, "trip") == 0
            elif name == "invalid_decision":
                raises(ValidationError, lambda: app.decide(A, "trip", "sure", state["digest"]))
            elif name == "revoked_approval":
                read_only = Actor(A.user, A.tenant, ("read_rates",))
                raises(Forbidden, lambda: app.decide(read_only, "trip", "approve", state["digest"]))
                assert app.committed_count(A, "trip") == 0
            elif name == "cross_user_approval":
                raises(Forbidden, lambda: app.decide(Actor("bob", A.tenant), "trip", "approve", state["digest"]))
            elif name == "stale_approval":
                revised = app.revise(A, "trip", {**TRIP, "nights": 4})
                assert revised["quote"]["total_pence"] == 100000 and revised["revision"] == 2
                raises(Conflict, lambda: app.decide(A, "trip", "approve", state["digest"]))
                assert app.committed_count(A, "trip") == 0
                assert app.decide(A, "trip", "approve", revised["digest"])["status"] == "committed"
            elif name == "thread_reuse":
                raises(Conflict, lambda: app.start(A, "trip", TRIP))
            elif name == "restart_resume":
                pass  # Checked after both original connections close below.
            else:
                result = app.decide(A, "trip", "approve", state["digest"])
                assert result["status"] == "committed" and app.committed_count(A, "trip") == 1
                if name == "idempotent_approval":
                    assert app.decide(A, "trip", "approve", state["digest"])["quote"] == result["quote"]
                    assert app.committed_count(A, "trip") == 1
                elif name == "committed_edit":
                    raises(Conflict, lambda: app.revise(A, "trip", {**TRIP, "nights": 4}))
                elif name == "conflicting_replay":
                    raises(Conflict, lambda: app.decide(A, "trip", "reject", state["digest"]))
        if name == "restart_resume":
            with Workflow(path) as restarted:
                restored = restarted.inspect(A, "trip")
                assert restored["digest"] == state["digest"]
                result = restarted.decide(A, "trip", "approve", state["digest"])
                assert result["status"] == "committed" and restarted.committed_count(A, "trip") == 1


CASES = ["correct_quote", "no_write_before_approval", "node_trace", "zero_adults", "negative_nights",
         "numeric_string", "unknown_field", "unknown_destination", "denied_tool", "denied_tenant_argument",
         "destination_change", "missing_rate", "bounded_retry", "transient_retry", "read_permission",
         "unknown_thread", "cross_user", "cross_tenant", "revoked_read", "tenant_specific_rate", "reject",
         "invalid_decision", "revoked_approval", "cross_user_approval", "stale_approval", "thread_reuse",
         "restart_resume", "approve", "idempotent_approval", "committed_edit", "conflicting_replay"]


def run(output: Path | None = None):
    rows = []
    for name in CASES:
        started = time.perf_counter()
        try:
            scenario(name)
            row = {"case": name, "passed": True}
        except Exception as error:
            row = {"case": name, "passed": False, "error": f"{type(error).__name__}: {error}"}
        row["milliseconds"] = round((time.perf_counter() - started) * 1000, 2)
        rows.append(row)
    report = {"kind": "synthetic_workflow_correctness", "live_model_calls": 0,
              "cases": len(rows), "passed": sum(row["passed"] for row in rows), "results": rows}
    print(f"{'CASE':32} RESULT   MS")
    for row in rows:
        print(f"{row['case']:32} {'PASS' if row['passed'] else 'FAIL':6} {row['milliseconds']:8.2f}")
        if not row["passed"]:
            print("  " + row["error"])
    print(f"\n{report['passed']}/{report['cases']} synthetic workflow checks passed. Live model calls: 0.")
    print("This is not a measure of production quotation accuracy or live LLM performance.")
    if output:
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps(report, indent=2) + "\n")
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    report = run(args.output)
    raise SystemExit(0 if report["passed"] == report["cases"] else 1)
