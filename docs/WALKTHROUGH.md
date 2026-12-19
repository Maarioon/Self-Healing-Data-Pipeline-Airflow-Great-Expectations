# Hands-on walkthrough: a pipeline that retries what is temporary and stops on what is permanent

When a data pipeline fails at 3 a.m., most failures are boring and temporary (a timeout, a throttled API, a dropped connection); retrying fixes them without waking anyone. A few failures are real (a changed schema, bad data) and retrying only wastes money or makes things worse. A **self-healing pipeline** tells the two apart automatically. This project implements the decision logic as tested Python (`pipeline/healing.py`, `pipeline/capacity.py`) and shows how it plugs into an **Airflow** DAG with a data-quality branch.

Time: about 60 minutes. Python 3.11+ for the logic. Airflow is optional to run the DAG (`pip install apache-airflow` with its constraints file, or the official Docker image). Great Expectations is the data-quality tool the DAG is designed to call.

---

## The decision tree

```
each hourly batch:
  an error happened?
     yes + transient + attempts left  -> self_heal_retry_batch (wait with exponential backoff)
     yes + permanent (or out of attempts) -> alert_unrecoverable (page a human)
  no error: validation passed?
     yes -> process_data_emr        no -> quarantine_batch (keep the data, do not load it)
```

---

## Step 1. Tests

```powershell
git clone https://github.com/Maarioon/Self-Healing-Data-Pipeline-Airflow-Great-Expectations.git
cd Self-Healing-Data-Pipeline-Airflow-Great-Expectations
python -m venv .venv; .\.venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt
pytest -q
```

## Step 2. Classify errors (`pipeline/healing.py`)

`classify(error)` calls an error **transient** if its text contains one of `timeout`, `connection reset`, `throttl`, `503`, `slowdown` (case-insensitive), otherwise **permanent**. Real outputs:

```text
"Read timeout on s3://x"   -> transient
"ThrottlingException"      -> transient
"HTTP 503"                 -> transient
"SlowDown please"          -> transient     (S3's rate-limit message)
"KeyError: 'id'"           -> permanent     (a bug or a schema change, retrying cannot fix it)
```

Text matching is crude but good enough to start; in production prefer exception **types** and error codes (`botocore` `ClientError` codes such as `ThrottlingException`) over substrings.

## Step 3. Back off (`backoff`)

`backoff(attempt, base=30, cap=900)` returns `min(cap, 30 x 2^attempt)` seconds. Real values for attempts 0 to 6:

```text
[30, 60, 120, 240, 480, 900, 900]
```

Doubling gives a struggling dependency room to recover; the 15 minute cap keeps the pipeline from sleeping for hours. Add random **jitter** so many pipelines do not retry at the same instant.

## Step 4. Decide (`decide`)

`decide(validation_passed, error, attempt, max_attempts=4)` returns the next task name. Real results:

| validation | error | attempt | decision |
|---|---|---|---|
| passed | none | 0 | `process_data_emr` |
| **failed** | none | 0 | `quarantine_batch` |
| passed | "Connection reset by peer" | 1 | `self_heal_retry_batch` |
| passed | "Connection reset by peer" | 4 | `alert_unrecoverable` (retries exhausted) |
| passed | "schema mismatch" | 0 | `alert_unrecoverable` (permanent) |
| failed | "timeout" | 2 | `self_heal_retry_batch` (the error takes priority; retry first) |

Two principles to notice: **errors are checked before validation results**, and **bad data is quarantined, not retried**: re-running a batch with a wrong schema will fail the same way every time.

## Step 5. Size the compute (`pipeline/capacity.py`)

`workers(total_gb, gb_per_worker=4.0, min_workers=2, max_workers=100)` picks the number of EMR Serverless workers: enough for the data, never below 2, never above 100 (a cost safety cap). Real values: 50 GB gives **13**, 1 GB gives **2**, 10,000 GB gives **100**, 8 GB gives 2, 9 GB gives 3. The ceiling protects you from a runaway input producing a huge bill; the floor avoids tiny, slow jobs.

## Step 6. The Airflow DAG (`dags/self_healing.py`)

The DAG `self_healing_pipeline` runs `@hourly` (`catchup=False`). A `BranchPythonOperator` (`validate_data_quality`) calls `decide(passed, error, attempt=ti.try_number - 1)` and Airflow follows the branch named by the returned string to one of four tasks: `process_data_emr`, `quarantine_batch`, `self_heal_retry_batch` or `alert_unrecoverable`.

Be clear about what is a stub: `validate_and_branch` currently hard-codes `passed, error = True, None`, and the four branch targets are `EmptyOperator`s. A comment marks the integration points. To make it real:

1. Replace the hard-coded values with a **Great Expectations checkpoint** run for `ctx["ds"]` (the expectation suite checks schema, nulls, ranges), mapping its success flag to `passed`; capture upstream task exceptions into `error`.
2. `process_data_emr`: submit an EMR Serverless job sized with `workers()`.
3. `quarantine_batch`: move the batch to a quarantine prefix and notify the data owner.
4. `self_heal_retry_batch`: wait `backoff(attempt)` and re-trigger the batch.
5. `alert_unrecoverable`: page via SNS or PagerDuty.

Run it locally with Docker (`apache/airflow` image), copy `dags/self_healing.py` and the `pipeline/` package into the DAGs folder, unpause the DAG and trigger a run; the Graph view shows which branch ran.

## Exercises

1. Add jitter to `backoff` and test its bounds with a seeded random generator.
2. Classify using `botocore` error codes instead of substrings.
3. Add a "circuit": after N unrecoverable failures in a day, stop scheduling.
4. Make `decide` return a reason string as well (for the alert message).
5. Write the Great Expectations suite (`expect_column_values_to_not_be_null`, `expect_table_columns_to_match_ordered_list`).

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| Every run goes to `process_data_emr` | The stub always passes | Wire in the real validation |
| Retries never stop | Attempt number not passed | Use `ti.try_number - 1` as shown |
| Pager noise | Everything classed permanent | Extend the transient list with your platform's real transient errors |
