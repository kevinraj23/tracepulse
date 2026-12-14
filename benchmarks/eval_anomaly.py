"""Benchmark B: Complete HDFS_v1 block-session Anomaly Detection benchmark."""

import os
import pathlib
import time

import numpy as np
import pandas as pd
from sklearn.metrics import (
    average_precision_score,
    precision_recall_fscore_support,
    roc_auc_score,
)
from sklearn.model_selection import train_test_split

from tracepulse.anomaly.session_detector import SessionAnomalyDetector


def resolve_loghub_dir() -> pathlib.Path:
    env_dir = os.getenv("LOGHUB_DATA_DIR", "").strip()
    if env_dir:
        return pathlib.Path(env_dir)
    return pathlib.Path(__file__).resolve().parents[1] / "data" / "raw"


def parse_event_sequence(raw_features: str) -> list[str]:
    """Parse Loghub Event_traces Features cell like '[E5,E22,E5]' into template IDs."""
    cleaned = str(raw_features).strip().strip("[]")
    if not cleaned:
        return []
    return [tok.strip() for tok in cleaned.split(",") if tok.strip()]


def _score_predictions(
    y_true: np.ndarray,
    y_pred: np.ndarray,
    scores: np.ndarray,
) -> dict[str, float]:
    precision, recall, f1, _ = precision_recall_fscore_support(
        y_true, y_pred, average="binary", zero_division=0
    )
    pr_auc = float(average_precision_score(y_true, scores))
    roc_auc = float(roc_auc_score(y_true, scores))
    return {
        "precision": float(precision),
        "recall": float(recall),
        "f1": float(f1),
        "pr_auc": pr_auc,
        "roc_auc": roc_auc,
    }


def main() -> None:
    data_dir = resolve_loghub_dir()
    traces_path = data_dir / "HDFS_v1" / "preprocessed" / "Event_traces.csv"
    labels_path = data_dir / "HDFS_v1" / "preprocessed" / "anomaly_label.csv"
    if not labels_path.exists():
        labels_path = data_dir / "anomaly_label.csv"

    if not traces_path.exists() or not labels_path.exists():
        print(
            f"[SKIP] Missing HDFS_v1 Event_traces.csv or anomaly_label.csv under {data_dir}. "
            "Run Kaggle Cell 3 with DOWNLOAD_FULL_HDFS_V1 = True."
        )
        return

    print(f"Benchmark B: HDFS_v1 Session Anomaly Detection (dir={data_dir})")
    max_sessions = int(os.getenv("TRACEPULSE_ANOMALY_MAX_SESSIONS", "100000"))

    traces_df = pd.read_csv(traces_path, usecols=["BlockId", "Features"])
    labels_df = pd.read_csv(labels_path, usecols=["BlockId", "Label"])
    merged = traces_df.merge(labels_df, on="BlockId", how="inner")

    if max_sessions > 0 and len(merged) > max_sessions:
        merged, _ = train_test_split(
            merged,
            train_size=max_sessions,
            stratify=merged["Label"],
            random_state=42,
        )
        merged = merged.reset_index(drop=True)

    y_all = (merged["Label"].astype(str).str.lower() == "anomaly").astype(int).to_numpy()
    block_ids = merged["BlockId"].astype(str).tolist()
    sequences = [parse_event_sequence(v) for v in merged["Features"].tolist()]

    idx_all = np.arange(len(block_ids))
    idx_train, idx_test = train_test_split(
        idx_all, test_size=0.4, stratify=y_all, random_state=42
    )

    train_seqs_mixed = [sequences[i] for i in idx_train]
    train_seqs_normal = [sequences[i] for i in idx_train if y_all[i] == 0]
    test_items = [(block_ids[i], sequences[i]) for i in idx_test]
    y_test = y_all[idx_test]

    train_anom_rate = float(np.mean(y_all[idx_train]))
    contamination = min(0.2, max(0.005, train_anom_rate))

    print(
        f"Total={len(block_ids):,} sessions | Train={len(idx_train):,} | "
        f"Test={len(idx_test):,} | Anomaly rate={np.mean(y_all):.2%}"
    )

    # Mode 1: Semi-supervised IsolationForest (trained strictly on Normal train sessions)
    t0 = time.perf_counter()
    semi_detector = SessionAnomalyDetector(
        contamination=contamination, n_estimators=100, random_state=42
    )
    semi_detector.fit(train_seqs_normal)
    semi_preds = semi_detector.predict(test_items)
    semi_sec = max(1e-9, time.perf_counter() - t0)
    semi_metrics = _score_predictions(
        y_test,
        np.array([1 if p.is_anomaly else 0 for p in semi_preds]),
        np.array([p.anomaly_score for p in semi_preds]),
    )

    # Mode 2: Unsupervised IsolationForest (trained on mixed traffic without label filtering)
    t1 = time.perf_counter()
    unsup_detector = SessionAnomalyDetector(
        contamination=contamination, n_estimators=100, random_state=42
    )
    unsup_detector.fit(train_seqs_mixed)
    unsup_preds = unsup_detector.predict(test_items)
    unsup_sec = max(1e-9, time.perf_counter() - t1)
    unsup_metrics = _score_predictions(
        y_test,
        np.array([1 if p.is_anomaly else 0 for p in unsup_preds]),
        np.array([p.anomaly_score for p in unsup_preds]),
    )

    print("\nSetup                        | Prec   | Recall | F1     | PR-AUC | ROC-AUC | Time")
    print("-" * 82)
    for label, m, sec in [
        ("IForest (Train-Normal Only)", semi_metrics, semi_sec),
        ("IForest (Unsupervised Mix)", unsup_metrics, unsup_sec),
    ]:
        print(
            f"{label:<28} | {m['precision']:.4f} | {m['recall']:.4f} | {m['f1']:.4f} | "
            f"{m['pr_auc']:.4f} | {m['roc_auc']:.4f}  | {sec:.2f}s"
        )


if __name__ == "__main__":
    main()
