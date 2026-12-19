# Self-Healing Data Pipeline with Airflow, Great Expectations & EMR Serverless: step-by-step guide

> Follow this document from top to bottom and you will have the whole project running on your own machine, understand every moving part, and know exactly what to change to build your own version. Commands are given for **Windows PowerShell** and for **macOS / Linux (bash)** wherever they differ.

## Contents

1. [What you are building](#what-you-are-building)
2. [Prerequisites](#prerequisites)
3. [Get the code](#get-the-code)
4. [Project map: what every file is for](#project-map-what-every-file-is-for)
5. [Set up your local environment](#set-up-your-local-environment)
6. [Build and understand it, step by step](#build-and-understand-it-step-by-step)
7. [Verify it works](#verify-it-works)
8. [How the CI pipeline protects you](#how-the-ci-pipeline-protects-you)
9. [Make it your own](#make-it-your-own)
10. [Troubleshooting](#troubleshooting)
11. [Clean up](#clean-up)
12. [Further reading](#further-reading)

## What you are building

An hourly pipeline that validates batches, retries transient failures with backoff, reroutes bad batches and sizes EMR capacity from incoming volume.

**The problem it solves.** An ad-tech platform processes tens of GB of logs hourly. Transient network errors and bad batches should be handled automatically, with humans paged only for unrecoverable failures.

![Architecture](architecture.svg)

*Figure 1: the architecture you will assemble. The same diagram, with a written walkthrough of every box and arrow, is in [architecture.md](architecture.md).*

| | |
|---|---|
| Difficulty | Beginner-friendly |
| Time to reproduce | 1 to 2 hours |
| What you need | Git, Python 3.11+ |
| Cloud cost | Nothing. Everything runs locally. |

**How much has been verified.** The unit tests pass (3 tests on the last run). Anything not listed here is a design described in the documentation rather than something measured.

## Prerequisites

Install each tool below, then run its check command. Every check should print a version number rather than an error.

| Tool | Windows (PowerShell) | macOS (Homebrew) | Check |
|---|---|---|---|
| Git | `winget install --id Git.Git -e` | `brew install git` | `git --version` |
| Python 3.12+ | `winget install --id Python.Python.3.12 -e` | `brew install python@3.12` | `python --version` |

On Linux use your package manager (`apt`, `dnf`, ...) or the vendor's download page for the same tools.

## Get the code

```bash
git clone https://github.com/Maarioon/Self-Healing-Data-Pipeline-Airflow-Great-Expectations.git
cd Self-Healing-Data-Pipeline-Airflow-Great-Expectations
```
Look around before you run anything:

```bash
ls            # macOS / Linux
dir           # Windows
```
## Project map: what every file is for

| Path | What it is |
|---|---|
| `.editorconfig` | Editor formatting rules |
| `.github/workflows/ci.yml` | GitHub Actions pipeline (lint, test, validate on every push and pull request) |
| `.gitignore` | Files Git must never track (virtualenvs, state, secrets) |
| `LICENSE` | MIT license |
| `README.md` | Project overview |
| `conftest.py` | pytest configuration so tests can import the project from the repo root |
| `dags/self_healing.py` | Airflow DAG (airflow is a runtime dependency, not needed for the unit tests). |
| `docs/architecture.md` | Documentation |
| `docs/architecture.svg` | Architecture diagram (vector) |
| `pipeline/__init__.py` | Package marker |
| `pipeline/capacity.py` | EMR Serverless worker sizing. |
| `pipeline/healing.py` | Decide what to do with a batch result. |
| `requirements-dev.txt` | Python dependencies |
| `tests/__init__.py` | Package marker |
| `tests/test_core.py` | Unit tests (3 test functions) |

## Set up your local environment

**Step 1. Create an isolated Python environment** so this project's packages do not mix with anything else on your machine.

Windows PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```
If PowerShell refuses to run the script, run `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned` once and retry.

macOS / Linux:

```bash
python3 -m venv .venv
source .venv/bin/activate
```
Your prompt now starts with `(.venv)`. Everything you install from here stays inside this folder.

**Step 2. Install the dependencies.**

```bash
pip install -r requirements-dev.txt
```
`requirements-dev.txt` lists exactly what is needed:

```text
pytest>=8
```
**Step 3. Run the tests.** This is the quickest way to prove your environment is correct.

```bash
python -m pytest -v
```
What you should see: every test line ending in `PASSED`, and a final summary like:

```text
3 passed, 1 warning in 0.09s
```
## Build and understand it, step by step

This is the heart of the guide. Each step explains **what** you are building, **why** it is designed that way, and shows the real code from this repository so you can copy the approach for your own project.

### Step 1. An Airflow DAG validates each hourly batch (Great Expectations checkpoint) and...

**What and why.** An Airflow DAG validates each hourly batch (Great Expectations checkpoint) and branches: process, quarantine, or retry-then-escalate.

**Status of this step.** This repository documents the step as part of the design, but does not ship a separate source file for it. To build it yourself: write the smallest module or script that does exactly this one job, give it a unit test in `tests/` that fails first, then connect it to the neighbouring steps using the data shapes shown in the surrounding code.

### Step 2. healing.py classifies errors (transient vs permanent), computes backoff and decides...

**What and why.** `healing.py` classifies errors (transient vs permanent), computes backoff and decides the branch; `capacity.py` chooses EMR Serverless worker counts from batch size.

**Files for this step:** `pipeline/capacity.py`, `pipeline/healing.py`

`pipeline/capacity.py` explained: EMR Serverless worker sizing.

| Name | Kind | Signature | Notes |
|---|---|---|---|
| `workers` | def | `(total_gb: float, gb_per_worker: float=4.0, min_workers: int=2, max_workers: int=100) -> int` | see source |

**Reading guide.** Read the code in this order; each entry says what the function takes, what it decides, what it calls and what it gives back, so you can follow the logic before reading the lines.

- `workers` (line 7)
  - **Takes** `total_gb` (`float`), `gb_per_worker` (`float`), `min_workers` (`int`), `max_workers` (`int`)
  - **Calls** `ceil`
  - **Returns** `max(min_workers, min(max_workers, math.ceil(total_gb / gb_per_worker))`

<details>
<summary><code>pipeline/capacity.py</code> (8 lines) &mdash; click to read the full file</summary>

```python
"""EMR Serverless worker sizing."""
from __future__ import annotations

import math


def workers(total_gb: float, gb_per_worker: float = 4.0, min_workers: int = 2, max_workers: int = 100) -> int:
    return max(min_workers, min(max_workers, math.ceil(total_gb / gb_per_worker)))
```

</details>

`pipeline/healing.py` explained: Decide what to do with a batch result.

| Name | Kind | Signature | Notes |
|---|---|---|---|
| `classify` | def | `(error: str) -> str` | see source |
| `backoff` | def | `(attempt: int, base: int=30, cap: int=900) -> int` | see source |
| `decide` | def | `(validation_passed: bool, error: str | None, attempt: int, max_attempts: int=4) -> str` | see source |

**Reading guide.** Read the code in this order; each entry says what the function takes, what it decides, what it calls and what it gives back, so you can follow the logic before reading the lines.

- `classify` (line 7)
  - **Takes** `error` (`str`)
  - **Calls** `any`
  - **Returns** `'transient' if any((t in e for t in TRANSIENT)) else 'permanent'`
- `backoff` (line 12)
  - **Takes** `attempt` (`int`), `base` (`int`), `cap` (`int`)
  - **Returns** `min(cap, base * 2 ** attempt)`
- `decide` (line 16)
  - **Takes** `validation_passed` (`bool`), `error` (`str | None`), `attempt` (`int`), `max_attempts` (`int`)
  - **Decides on** `error is not None`; `classify(error) == 'transient' and attempt < max_attempts`
  - **Calls** `classify`
  - **Returns** `'process_data_emr' if validation_passed else 'quarantine_batch'`; `'alert_unrecoverable'`; `'self_heal_retry_batch'`

<details>
<summary><code>pipeline/healing.py</code> (21 lines) &mdash; click to read the full file</summary>

```python
"""Decide what to do with a batch result."""
from __future__ import annotations

TRANSIENT = ("timeout", "connection reset", "throttl", "503", "slowdown")


def classify(error: str) -> str:
    e = error.lower()
    return "transient" if any(t in e for t in TRANSIENT) else "permanent"


def backoff(attempt: int, base: int = 30, cap: int = 900) -> int:
    return min(cap, base * 2 ** attempt)


def decide(validation_passed: bool, error: str | None, attempt: int, max_attempts: int = 4) -> str:
    if error is not None:
        if classify(error) == "transient" and attempt < max_attempts:
            return "self_heal_retry_batch"
        return "alert_unrecoverable"
    return "process_data_emr" if validation_passed else "quarantine_batch"
```

</details>

**Checkpoint 2.** Run `python -m pytest -v` again; the tests that exercise these files must still pass. If a test fails, the failure message names the exact function and the expected value.

### Step 3. Slack is notified only for unrecoverable errors, and the message carries the batch id...

**What and why.** Slack is notified only for unrecoverable errors, and the message carries the batch id and attempted remediations.

**Status of this step.** This repository documents the step as part of the design, but does not ship a separate source file for it. To build it yourself: write the smallest module or script that does exactly this one job, give it a unit test in `tests/` that fails first, then connect it to the neighbouring steps using the data shapes shown in the surrounding code.

### Step 4. Supporting files that wire the pieces together

**What and why.** Supporting files that wire the pieces together

**Files for this step:** `dags/self_healing.py`

`dags/self_healing.py` explained: Airflow DAG (airflow is a runtime dependency, not needed for the unit tests).

| Name | Kind | Signature | Notes |
|---|---|---|---|
| `validate_and_branch` | def | `(**ctx)` | see source |

**Reading guide.** Read the code in this order; each entry says what the function takes, what it decides, what it calls and what it gives back, so you can follow the logic before reading the lines.

- `validate_and_branch` (line 11)
  - **Calls** `decide`
  - **Returns** `decide(passed, error, attempt=ctx['ti'].try_number - 1)`

<details>
<summary><code>dags/self_healing.py</code> (19 lines) &mdash; click to read the full file</summary>

```python
"""Airflow DAG (airflow is a runtime dependency, not needed for the unit tests)."""
from datetime import datetime

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator

from pipeline.healing import decide


def validate_and_branch(**ctx):
    # In production: run the Great Expectations checkpoint for ctx["ds"] and read any upstream error from XCom.
    passed, error = True, None
    return decide(passed, error, attempt=ctx["ti"].try_number - 1)


with DAG("self_healing_pipeline", start_date=datetime(2026, 1, 1), schedule="@hourly", catchup=False) as dag:
    branch = BranchPythonOperator(task_id="validate_data_quality", python_callable=validate_and_branch)
    branch >> [EmptyOperator(task_id=t) for t in ("process_data_emr", "quarantine_batch", "self_heal_retry_batch", "alert_unrecoverable")]
```

</details>

**Checkpoint 4.** Run `python -m pytest -v` again; the tests that exercise these files must still pass. If a test fails, the failure message names the exact function and the expected value.

## Verify it works

The tests are the executable specification of the behaviour. Run them all, then one file or one test while you work:

```bash
python -m pytest -v
python -m pytest tests/ -k <word-in-test-name> -v
```
| Test file | Test | What it proves |
|---|---|---|
| `tests/test_core.py` | `test_classification_and_backoff` | Classification and backoff. |
| `tests/test_core.py` | `test_branch_decisions` | Branch decisions. |
| `tests/test_core.py` | `test_capacity_is_bounded` | Capacity is bounded. |

To see that a test genuinely protects behaviour, break the code on purpose (for example change a threshold constant), run the tests, watch the matching test fail with a clear message, then undo the change.

**Further checks suggested by the project:**

- `pytest` covers classification, backoff schedule, branch decisions and capacity bounds.

## How the CI pipeline protects you

`.github/workflows/ci.yml` runs automatically on every push and pull request on GitHub, so nobody can merge code that breaks the checks. Its steps, in order:


Open the **Actions** tab of your fork to watch it run. A red cross means a step failed; click it to read the log, fix the cause locally with the same command, and push again.

<details>
<summary><code>.github/workflows/ci.yml</code> (18 lines) &mdash; click to read the full file</summary>

```yaml
name: ci
on:
  pull_request:
  push:
    branches: [main]

permissions:
  contents: read

jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
        with: { python-version: "3.12", cache: pip }
      - run: pip install -r requirements-dev.txt
      - run: python -m pytest -q
```

</details>

## Make it your own

Follow this checklist to turn the project into your own, not a copy of mine:

1. **Fork or copy.** Click *Fork* on GitHub (or `git clone` then delete `.git` and run `git init`) so history starts clean.
2. **Rename identifiers.** Search for the project's resource and package names and replace them with yours: `git grep -n "<old-name>"`.
3. **Swap the inputs.** Replace sample data and config values with your own sources, keeping the data shapes the tests expect.
4. **Change one behaviour at a time.** Write or edit a test first, watch it fail, change the code until it passes.
5. **Keep the tests green.** They are your safety net when you change thresholds, schemas or rules.
6. **Update the diagram** in `docs/architecture.svg` and the notes in `docs/architecture.md` whenever the design changes, so the documentation stays true.
7. **Never commit secrets or account IDs.** Use environment variables or a secret manager; `.gitignore` already excludes common secret files.

### Design decisions you should understand before changing anything

| Challenge | Approach |
|---|---|
| Transient errors paging humans | Timeouts/throttling retry with backoff; only exhausted retries escalate |
| Bad batches blocking the hour | Failing validation quarantines the batch and lets later hours proceed |
| Over/under-provisioning | Capacity is derived from volume with min/max bounds |

## Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| `python` is not recognized | Python not on PATH | Reinstall and tick *Add python.exe to PATH*; or use `py` on Windows |
| `ModuleNotFoundError` when running tests | Virtual environment not active or dependencies not installed | Activate `.venv`, then re-run the install command |
| PowerShell: *running scripts is disabled* | Execution policy | `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned` |
| `pytest` collects 0 tests | Wrong directory | Run it from the repository root, where `conftest.py` lives |

## Clean up

Leave the Python environment with `deactivate` and delete the `.venv` folder when you no longer need it.

## Further reading

- [Apache Airflow documentation](https://airflow.apache.org/docs/)
- [pytest documentation](https://docs.pytest.org/)
- [Great Expectations documentation](https://docs.greatexpectations.io/)
- [GitHub Actions documentation](https://docs.github.com/actions)

- Architecture write-up for this repo: [architecture.md](architecture.md)

