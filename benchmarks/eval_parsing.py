"""Benchmark A: Loghub template parsing evaluation (Grouping & Parsing Accuracy)."""

from collections import defaultdict
import os
import pathlib
import time
from typing import Sequence

import pandas as pd

from tracepulse.parsing.drain_parser import DrainLogParser, LogFormat, normalize_template


def compute_grouping_accuracy(
    gt_event_ids: Sequence[str],
    pred_template_ids: Sequence[str],
) -> float:
    """Compute Logpai Grouping Accuracy (1-to-1 cluster partition match rate)."""
    if len(gt_event_ids) != len(pred_template_ids):
        raise ValueError("Ground-truth and prediction lengths must match")
    total = len(gt_event_ids)
    if total == 0:
        return 0.0

    gt_clusters: dict[str, set[int]] = defaultdict(set)
    pred_clusters: dict[str, set[int]] = defaultdict(set)
    for idx, (gt_id, pred_id) in enumerate(zip(gt_event_ids, pred_template_ids)):
        gt_clusters[str(gt_id)].add(idx)
        pred_clusters[str(pred_id)].add(idx)

    pred_by_frozen = {frozenset(idxs): pid for pid, idxs in pred_clusters.items()}
    matched_lines = 0
    for gt_idxs in gt_clusters.values():
        if frozenset(gt_idxs) in pred_by_frozen:
            matched_lines += len(gt_idxs)
    return matched_lines / total


def resolve_loghub_dir() -> pathlib.Path:
    """Locate Loghub datasets from LOGHUB_DATA_DIR or repo data/raw."""
    env_dir = os.getenv("LOGHUB_DATA_DIR", "").strip()
    if env_dir:
        return pathlib.Path(env_dir)
    return pathlib.Path(__file__).resolve().parents[1] / "data" / "raw"


def evaluate_dataset(
    data_dir: pathlib.Path,
    *,
    dataset_name: str,
    log_file: str,
    structured_csv: str,
    log_format: LogFormat,
) -> dict[str, float | int | str] | None:
    """Run DrainLogParser over a Loghub 2k benchmark file and score against CSV."""
    raw_path = data_dir / log_file
    csv_path = data_dir / structured_csv
    if not raw_path.exists() or not csv_path.exists():
        print(f"[SKIP] {dataset_name}: missing {raw_path.name} or {csv_path.name} in {data_dir}")
        return None

    lines = raw_path.read_text(encoding="utf-8", errors="replace").splitlines()
    df = pd.read_csv(csv_path)
    if len(lines) != len(df):
        raise ValueError(
            f"{dataset_name}: line count ({len(lines)}) != structured CSV rows ({len(df)})"
        )

    parser = DrainLogParser(log_format=log_format, depth=4, sim_th=0.4)
    start = time.perf_counter()
    parsed = parser.parse_batch(lines)
    elapsed = max(1e-9, time.perf_counter() - start)

    gt_ids = df["EventId"].astype(str).tolist()
    gt_templates = [normalize_template(str(t)) for t in df["EventTemplate"].tolist()]
    pred_ids = [ev.template_id for ev in parsed]
    pred_templates = [ev.template for ev in parsed]

    ga = compute_grouping_accuracy(gt_ids, pred_ids)
    pa = sum(1 for g, p in zip(gt_templates, pred_templates) if g == p) / len(gt_templates)

    return {
        "dataset": dataset_name,
        "lines": len(lines),
        "gt_templates": len(set(gt_ids)),
        "pred_templates": len(set(pred_ids)),
        "grouping_accuracy": ga,
        "parsing_accuracy": pa,
        "elapsed_sec": elapsed,
        "lines_per_sec": len(lines) / elapsed,
    }


def main() -> None:
    data_dir = resolve_loghub_dir()
    print(f"Benchmark A: Loghub Template Parsing (dir={data_dir})")
    specs: list[tuple[str, str, str, LogFormat]] = [
        ("HDFS_2k", "HDFS_2k.log", "HDFS_2k.log_structured.csv", "hdfs"),
        ("Linux_2k", "Linux_2k.log", "Linux_2k.log_structured.csv", "linux"),
    ]
    results = []
    for name, log_file, csv_file, fmt in specs:
        res = evaluate_dataset(
            data_dir,
            dataset_name=name,
            log_file=log_file,
            structured_csv=csv_file,
            log_format=fmt,
        )
        if res is not None:
            results.append(res)

    if not results:
        print("No Loghub 2k files found. Run Kaggle Cell 3 first or place files in data/raw/.")
        return

    print("\nDataset   | Lines | GT Tpl | Pred Tpl | Grouping Acc | Template Match | Throughput")
    print("-" * 82)
    for r in results:
        print(
            f"{str(r['dataset']):<9} | {int(r['lines']):<5} | {int(r['gt_templates']):<6} | "
            f"{int(r['pred_templates']):<8} | {float(r['grouping_accuracy']):>11.2%} | "
            f"{float(r['parsing_accuracy']):>13.2%} | {float(r['lines_per_sec']):>8.0f} lines/s"
        )


if __name__ == "__main__":
    main()
