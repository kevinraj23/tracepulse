"""Unit checks for Loghub benchmark metric helpers."""

from benchmarks.eval_anomaly import parse_event_sequence
from benchmarks.eval_parsing import compute_grouping_accuracy


def test_grouping_accuracy_exact_and_split_clusters() -> None:
    gt = ["E1", "E1", "E2", "E2"]
    pred_exact = ["h1", "h1", "h2", "h2"]
    assert compute_grouping_accuracy(gt, pred_exact) == 1.0

    # E1 matches 1-to-1, E2 is wrongly split into h2 and h3 => 2/4 = 0.5
    pred_split = ["h1", "h1", "h2", "h3"]
    assert compute_grouping_accuracy(gt, pred_split) == 0.5


def test_parse_event_sequence() -> None:
    assert parse_event_sequence("[E5,E22,E5]") == ["E5", "E22", "E5"]
    assert parse_event_sequence("[]") == []
