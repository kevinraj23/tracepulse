"""Session-aware IsolationForest anomaly detector over log template sequences."""

from collections import Counter
from dataclasses import dataclass
import re
from typing import Iterable, Sequence

import numpy as np
from sklearn.ensemble import IsolationForest

_HDFS_BLOCK_RE = re.compile(r"(blk_-?\d+)")
_GENERIC_SESSION_RE = re.compile(
    r"(?:session_id|trace_id|request_id)=([A-Za-z0-9_.-]+)"
)


def extract_session_id(raw_line: str, *, fallback: str = "default") -> str:
    """Extract an explicit session/block identifier without cross-boundary slicing."""
    block_match = _HDFS_BLOCK_RE.search(raw_line)
    if block_match:
        return block_match.group(1)
    generic_match = _GENERIC_SESSION_RE.search(raw_line)
    if generic_match:
        return generic_match.group(1)
    return fallback


@dataclass(frozen=True)
class SessionPrediction:
    """Anomaly scoring outcome for a single log session."""

    session_id: str
    is_anomaly: bool
    anomaly_score: float
    total_events: int
    unknown_template_count: int
    unknown_template_ids: tuple[str, ...]


class SessionAnomalyDetector:
    """Counts per-session template occurrences and scores with IsolationForest."""

    def __init__(
        self,
        *,
        contamination: float | str = "auto",
        n_estimators: int = 100,
        random_state: int = 42,
        flag_unknown_templates: bool = True,
    ) -> None:
        self._contamination = contamination
        self._n_estimators = n_estimators
        self._random_state = random_state
        self._flag_unknown_templates = flag_unknown_templates
        self._vocab: dict[str, int] = {}
        self._model: IsolationForest | None = None

    @property
    def vocab_size(self) -> int:
        return len(self._vocab)

    def _vectorize(
        self,
        sessions: Sequence[Sequence[str]],
    ) -> tuple[np.ndarray, list[list[str]]]:
        num_known = len(self._vocab)
        # +2 columns: [unknown_template_count, total_events]
        matrix = np.zeros((len(sessions), num_known + 2), dtype=np.float64)
        unknown_per_session: list[list[str]] = []

        for row_idx, seq in enumerate(sessions):
            unknowns: list[str] = []
            for tpl_id in seq:
                col = self._vocab.get(tpl_id)
                if col is not None:
                    matrix[row_idx, col] += 1.0
                else:
                    matrix[row_idx, num_known] += 1.0
                    if tpl_id not in unknowns:
                        unknowns.append(tpl_id)
            matrix[row_idx, num_known + 1] = float(len(seq))
            unknown_per_session.append(unknowns)
        return matrix, unknown_per_session

    def fit(self, sessions: Sequence[Sequence[str]]) -> "SessionAnomalyDetector":
        """Build template vocabulary and fit IsolationForest on training sessions."""
        if not sessions:
            raise ValueError("Cannot fit SessionAnomalyDetector on empty sessions")

        seen: Counter[str] = Counter()
        for seq in sessions:
            seen.update(seq)
        # Stable sorted vocabulary for deterministic feature alignment.
        self._vocab = {tpl_id: idx for idx, tpl_id in enumerate(sorted(seen.keys()))}

        x_train, _ = self._vectorize(sessions)
        self._model = IsolationForest(
            n_estimators=self._n_estimators,
            contamination=self._contamination,
            random_state=self._random_state,
            n_jobs=1,
        )
        self._model.fit(x_train)
        return self

    def predict(
        self,
        session_items: Iterable[tuple[str, Sequence[str]]],
    ) -> list[SessionPrediction]:
        """Predict anomaly labels and scores (higher score = more anomalous)."""
        if self._model is None:
            raise RuntimeError("SessionAnomalyDetector must be fitted before predict()")

        items = list(session_items)
        if not items:
            return []

        sequences = [seq for _, seq in items]
        x_eval, unknowns = self._vectorize(sequences)
        preds = self._model.predict(x_eval)  # -1 = outlier, 1 = inlier
        # Negate score_samples so larger score indicates stronger anomaly.
        scores = -self._model.score_samples(x_eval)

        results: list[SessionPrediction] = []
        for idx, (session_id, seq) in enumerate(items):
            unknown_list = unknowns[idx]
            unknown_count = int(x_eval[idx, len(self._vocab)])
            has_unknown = unknown_count > 0
            # IsolationForest cannot split on unknown_template_count if it was 0 across
            # normal-only training rows, so pair IForest with explicit novelty detection.
            score = float(scores[idx]) + (0.25 if (self._flag_unknown_templates and has_unknown) else 0.0)
            is_anom = bool(preds[idx] == -1) or (self._flag_unknown_templates and has_unknown)
            results.append(
                SessionPrediction(
                    session_id=session_id,
                    is_anomaly=is_anom,
                    anomaly_score=score,
                    total_events=len(seq),
                    unknown_template_count=unknown_count,
                    unknown_template_ids=tuple(unknown_list),
                )
            )
        return results
