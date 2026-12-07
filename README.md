# LangGraph Quote Review

A travel quote workflow with persisted LangGraph state, bounded tool access and approval tied to the exact quote version. Python owns prices and permissions; an optional model proposes a read-only rate lookup.

## Run locally

Python 3.12 is the supported baseline. No credentials or external services are needed for the default demonstration.

```sh
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install --require-hashes -r requirements.txt
python demo.py
python evals.py --output results/offline-evals.json
python -m pytest -q
```

The demo prices two adults for three nights in London at a fictional £125 per adult per night: **£750**. It pauses, closes the database connections, then resumes from the SQLite checkpoint in a fresh application instance. Type `approve` to save one approved quote; any other answer rejects it. Its temporary database is removed when the demo exits.

## Architecture

```mermaid
flowchart LR
  A[Validate request] --> B[Propose allowed lookup]
  B --> C[Read tenant rate]
  C --> D[Calculate price in integer pence]
  D --> E[Persist and interrupt for review]
  E -->|Approve current digest| F[Idempotent commit]
  E -->|Reject| G[End without saving quote]
```

- `workflow.py`: real `StateGraph`, `SqliteSaver`, `interrupt` and `Command(resume=...)` execution. Node traces record workflow progression.
- Strict Pydantic contracts reject unknown fields, invalid quantities, unsupported tools and model-supplied tenant arguments.
- A trusted `Actor` supplies identity, tenant and permissions. The application checks thread ownership before reading or resuming state and checks current permissions again at approval.
- `thread_id` locates a checkpoint; **it is not authorization**. A server integrating this code must derive Actor from authenticated identity and expose only the guarded application methods, never the raw graph.
- A SHA-256 digest binds the human decision to the request, revision and calculated quote. Editing the draft requires reviewing a new digest; stale approvals fail.
- Only the commit node writes the approved business record. A unique thread key makes approval replay idempotent. Checkpoint writes and business writes use separate connections; they are not a single transaction.
- Transient provider failures are retried at most three times. Offline retry delays are shortened for tests; the optional provider uses backoff and jitter. Validation and permission failures are not retried.

## Evaluation evidence

The committed [offline report](results/offline-evals.json) records **31/31 passing synthetic workflow checks** and **zero live model calls**. Run `python evals.py` to print the result table and reproduce the report. The pytest suite executes the same scenarios.

| Coverage | Examples |
| --- | --- |
| Contracts and arithmetic | Correct quote, invalid counts/types, extra fields, missing rate |
| Tool boundaries | Unsupported tool, injected tenant argument, changed destination |
| Identity and permissions | Cross-user and cross-tenant reads, inaccessible threads, revoked read/approval |
| Human review | No business write before approval, rejection, invalid/stale decisions, edited drafts |
| Recovery and replay | Checkpoint restart, bounded retries, transient recovery, duplicate approval, conflicting replay |

These results measure this application under a scripted policy. They do **not** measure LLM answer quality, real travel prices or production success rates. My professional VOSAIO results are separate from this synthetic demonstration.

## Optional live proposal

`providers.py` includes an opt-in OpenAI structured-output adapter. Export `OPENAI_API_KEY` and `OPENAI_MODEL` in your shell, then run `python demo.py --live`. Use a model supporting Chat Completions JSON-schema structured outputs. This sends the fictional destination and passenger counts to OpenAI and can incur API charges; default runs never do so. The live adapter has not been verified against a paid endpoint. The CLI disables hosted LangSmith tracing even if inherited settings enable it.

The model can propose only `lookup_rate` and a confirmed destination. It cannot choose a tenant, set money or approve a quote. Failed live calls never silently switch to a successful scripted answer.

## Delivery

GitHub Actions installs the hash-locked requirements on Python 3.12, executes pytest and the evaluation CLI, and uploads the resulting report. MIT licensed. All rate tables and identities are invented; no employer code or client records are included.

## Limitations and next steps

- Local demonstration, with no HTTP server, login system or production deployment.
- SQLite and a per-instance lock suit this example; concurrent multi-worker graph execution has not been validated. Deployment needs shared durable storage, concurrency control, authenticated requests and operational monitoring.
- The checkpoint database contains workflow state and actor context. Production use needs restricted database access, retention and encryption policies; this is not a security certification.
- Rates assume one room per adult and exclude tax, transport, availability and booking actions.
- The scripted policy is predictable. Model-quality evaluation, broader adversarial inputs, load testing and live provider verification remain separate work.

## References

[LangGraph interrupts](https://docs.langchain.com/oss/python/langgraph/interrupts) · [Persistence](https://docs.langchain.com/oss/python/langgraph/persistence) · [Structured outputs](https://developers.openai.com/api/docs/guides/structured-outputs)
