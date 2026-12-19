from pipeline.capacity import workers
from pipeline.healing import backoff, classify, decide


def test_classification_and_backoff():
    assert classify("Read timeout on s3://x") == "transient" and classify("KeyError: 'id'") == "permanent"
    assert [backoff(i) for i in range(6)] == [30, 60, 120, 240, 480, 900]


def test_branch_decisions():
    assert decide(True, None, 0) == "process_data_emr"
    assert decide(False, None, 0) == "quarantine_batch"
    assert decide(True, "Connection reset by peer", 1) == "self_heal_retry_batch"
    assert decide(True, "Connection reset by peer", 4) == "alert_unrecoverable"
    assert decide(True, "schema mismatch", 0) == "alert_unrecoverable"


def test_capacity_is_bounded():
    assert workers(50) == 13 and workers(1) == 2 and workers(10_000) == 100
