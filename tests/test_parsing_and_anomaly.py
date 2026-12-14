"""Unit tests for Drain deterministic template IDs and session IsolationForest."""

from datetime import datetime, timezone

from tracepulse.anomaly.session_detector import (
    SessionAnomalyDetector,
    extract_session_id,
)
from tracepulse.parsing.drain_parser import (
    DrainLogParser,
    compute_template_id,
    extract_log_content,
)
from tracepulse.queue.models import JobRecord, JobStatus
from tracepulse.worker import drain_process_logs


def test_drain_template_ids_are_identical_across_independent_workers() -> None:
    worker_a = DrainLogParser(log_format="hdfs")
    worker_b = DrainLogParser(log_format="hdfs")

    # Worker A sees different templates first, so Drain3's internal integer cluster_id
    # would differ across workers; TracePulse template_id must remain identical.
    worker_a.parse_line(
        "081109 203615 148 INFO dfs.DataNode: Verification succeeded for blk_101"
    )
    ev_a = worker_a.parse_line(
        "081109 203616 149 INFO dfs.FSNamesystem: BLOCK* NameSystem.allocateBlock: /user/a/part-0 blk_202"
    )
    ev_b = worker_b.parse_line(
        "081109 204000 999 INFO dfs.FSNamesystem: BLOCK* NameSystem.allocateBlock: /user/a/part-0 blk_999"
    )

    assert ev_a.template == ev_b.template
    assert ev_a.template_id == ev_b.template_id
    assert ev_a.template_id == compute_template_id(ev_a.template)


def test_header_extraction_for_hdfs_linux_and_generic() -> None:
    hdfs_line = "081109 203615 148 INFO dfs.DataNode$DataXceiver: Receiving block blk_-1608999687919862906 src: /10.250.19.102:54106 dest: /10.250.19.102:50010"
    assert extract_log_content(hdfs_line, log_format="hdfs").startswith("Receiving block")

    linux_line = "Jun 14 15:16:01 combo sshd(pam_unix)[19939]: authentication failure; logname= uid=0"
    assert extract_log_content(linux_line, log_format="linux").startswith("authentication failure")

    generic_line = "2026-12-12 01:02:11 ERROR Block blk_104 failed on 10.0.1.4"
    assert extract_log_content(generic_line, log_format="generic") == "Block blk_104 failed on 10.0.1.4"


def test_session_id_extraction_never_slices_across_blocks() -> None:
    assert (
        extract_session_id("Receiving block blk_-1608999687919862906 src: /10.0.0.1:5001")
        == "blk_-1608999687919862906"
    )
    assert extract_session_id("trace_id=req-42 status=500") == "req-42"
    assert extract_session_id("unscoped system message", fallback="job-abc") == "job-abc"


def test_isolation_forest_flags_unseen_failure_templates_and_structural_outliers() -> None:
    normal_sessions = [
        ["tpl_recv", "tpl_write", "tpl_ack"] for _ in range(50)
    ] + [
        ["tpl_recv", "tpl_write", "tpl_write", "tpl_ack"] for _ in range(25)
    ] + [
        ["tpl_recv", "tpl_recv", "tpl_write", "tpl_ack"] for _ in range(25)
    ]

    detector = SessionAnomalyDetector(contamination=0.05, random_state=42)
    detector.fit(normal_sessions)
    assert detector.vocab_size == 3

    preds = detector.predict(
        [
            ("blk_normal", ["tpl_recv", "tpl_write", "tpl_ack"]),
            (
                "blk_corrupt",
                ["tpl_recv", "tpl_unknown_oom", "tpl_unknown_panic", "tpl_unknown_abort"],
            ),
            (
                "blk_burst_retry",
                ["tpl_recv"] * 12 + ["tpl_write"] * 10,
            ),
        ]
    )
    by_id = {p.session_id: p for p in preds}
    assert by_id["blk_normal"].is_anomaly is False
    assert by_id["blk_corrupt"].is_anomaly is True
    assert by_id["blk_corrupt"].unknown_template_count == 3
    assert by_id["blk_corrupt"].anomaly_score > by_id["blk_normal"].anomaly_score
    assert by_id["blk_burst_retry"].is_anomaly is True
    assert by_id["blk_burst_retry"].unknown_template_count == 0
    assert by_id["blk_burst_retry"].anomaly_score > by_id["blk_normal"].anomaly_score


def test_drain_worker_handler_summarizes_sessions_and_templates() -> None:
    now = datetime(2026, 12, 14, 0, 0, 0, tzinfo=timezone.utc)
    job = JobRecord(
        id="job-123",
        tenant_id="acme",
        content_sha256="abc",
        raw_logs=[
            "081109 203615 148 INFO dfs.DataNode: Receiving block blk_101 src: /10.0.0.1:5001 dest: /10.0.0.2:50010",
            "081109 203616 148 INFO dfs.DataNode: Receiving block blk_202 src: /10.0.0.3:5002 dest: /10.0.0.4:50010",
            "081109 203617 149 ERROR dfs.DataNode: WriteBlock blk_202 failed on 10.0.0.4",
        ],
        status=JobStatus.RUNNING,
        fencing_token=1,
        worker_id="w1",
        lease_expires_at=now,
        attempts=1,
        max_attempts=3,
        next_run_at=now,
        last_error=None,
        created_at=now,
        updated_at=now,
    )
    summary = drain_process_logs(job)
    assert summary["line_count"] == 3
    assert summary["error_lines"] == 1
    assert summary["session_count"] == 2
    assert summary["unique_templates"] == 2
