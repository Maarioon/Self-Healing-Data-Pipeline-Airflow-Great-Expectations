# Self-Healing Data Pipeline with Airflow, Great Expectations & EMR Serverless

An hourly pipeline that validates batches, retries transient failures with backoff, reroutes bad batches and sizes EMR capacity from incoming volume.

![Architecture](docs/architecture.svg)

## Problem

An ad-tech platform processes tens of GB of logs hourly. Transient network errors and bad batches should be handled automatically, with humans paged only for unrecoverable failures.

## Architecture

- An Airflow DAG validates each hourly batch (Great Expectations checkpoint) and branches: process, quarantine, or retry-then-escalate.
- `healing.py` classifies errors (transient vs permanent), computes backoff and decides the branch; `capacity.py` chooses EMR Serverless worker counts from batch size.
- Slack is notified only for unrecoverable errors, and the message carries the batch id and attempted remediations.

| Component | Role |
|---|---|
| `pipeline/healing.py` | Error classification, retry/backoff, branch decision |
| `pipeline/capacity.py` | EMR Serverless sizing from file volume |
| `dags/self_healing.py` | Airflow DAG using BranchPythonOperator |

## Operational challenges and how this design handles them

| Challenge | Approach |
|---|---|
| Transient errors paging humans | Timeouts/throttling retry with backoff; only exhausted retries escalate |
| Bad batches blocking the hour | Failing validation quarantines the batch and lets later hours proceed |
| Over/under-provisioning | Capacity is derived from volume with min/max bounds |

## Getting started

```bash
pip install -r requirements-dev.txt && python -m pytest
```

## How to prove it works

- `pytest` covers classification, backoff schedule, branch decisions and capacity bounds.

## Layout

```
src dirs   pipeline
other       dags
tests/      unit tests
```

## License

MIT
