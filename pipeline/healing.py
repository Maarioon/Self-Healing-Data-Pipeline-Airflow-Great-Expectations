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
