"""EMR Serverless worker sizing."""
from __future__ import annotations

import math


def workers(total_gb: float, gb_per_worker: float = 4.0, min_workers: int = 2, max_workers: int = 100) -> int:
    return max(min_workers, min(max_workers, math.ceil(total_gb / gb_per_worker)))
