"""One local quote, real SQLite checkpoints, review pause and approval."""
import os
# The default demo/eval must not emit traces to hosted services.
os.environ["LANGSMITH_TRACING"] = "false"
os.environ["LANGCHAIN_TRACING_V2"] = "false"
import argparse
import tempfile
from pathlib import Path
from workflow import Actor, Workflow

parser = argparse.ArgumentParser()
parser.add_argument("--live", action="store_true", help="Opt in to one external proposal-model request; requires your configured model and key")
args = parser.parse_args()
policy = None
if args.live:
    from providers import OpenAIProposal
    policy = OpenAIProposal()

actor = Actor("demo-adviser", "demo-a")
with tempfile.TemporaryDirectory(prefix="quote-review-demo-") as directory:
    path = Path(directory) / "state.sqlite"
    with Workflow(path, policy) as app:
        pending = app.start(actor, "example-trip", {"destination": "London", "adults": 2, "nights": 3})
        print("Graph paused for human review:", pending["quote"])
        print("Committed records before approval:", app.committed_count(actor, "example-trip"))
        approval_digest = pending["digest"]
    print("Connections closed. Resuming the checkpoint in a fresh application instance.")
    answer = input("Approve this £750.00 illustrative quote? Type approve, otherwise reject: ")
    with Workflow(path) as restarted:
        result = restarted.decide(actor, "example-trip", "approve" if answer == "approve" else "reject", approval_digest)
        print("Result:", result["status"])
        print("Committed records:", restarted.committed_count(actor, "example-trip"))
