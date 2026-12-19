# Self-Healing Data Pipeline with Airflow, Great Expectations & EMR Serverless

> **New here? Start with the [step-by-step guide](docs/STEP-BY-STEP.md)** and the **[hands-on walkthrough](docs/WALKTHROUGH.md).** The guide walks through prerequisites, setup, building each component, deploying, verifying, troubleshooting and adapting the project to your own.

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

Full detail, with Windows and macOS/Linux commands, expected output and troubleshooting, is in the [step-by-step guide](docs/STEP-BY-STEP.md). The short version:

1. Install Git and Python 3.11+ (add Docker Desktop and Terraform if the guide's prerequisites list them).
2. Clone and enter the repo: `git clone https://github.com/Maarioon/Self-Healing-Data-Pipeline-Airflow-Great-Expectations.git` then `cd` into it.
3. Create and activate a virtual environment: `python -m venv .venv` then `.\.venv\Scripts\Activate.ps1` (Windows) or `source .venv/bin/activate` (macOS/Linux).
4. Install and test:

```bash
pip install -r requirements-dev.txt && python -m pytest
```

5. Continue with *Build and understand it, step by step* in the guide to run the stack, deploy and adapt it.

## How to prove it works

- `pytest` covers classification, backoff schedule, branch decisions and capacity bounds.

## Layout

Every tracked file and what it is for (the step-by-step guide explains each one in depth):

| Path | What it is |
|---|---|
| `.github/workflows/ci.yml` | GitHub Actions pipeline (lint, test, validate on every push and pull request) |
| `README.md` | Project overview |
| `conftest.py` | pytest configuration so tests can import the project from the repo root |
| `dags/self_healing.py` | Airflow DAG (airflow is a runtime dependency, not needed for the unit tests). |
| `docs/architecture.md` | Documentation |
| `pipeline/capacity.py` | EMR Serverless worker sizing. |
| `pipeline/healing.py` | Decide what to do with a batch result. |
| `requirements-dev.txt` | Python dependencies |
| `tests/test_core.py` | Unit tests (3 test functions) |

## License

MIT
