"""Deterministic Drain3 log template parser with SHA-256 template IDs."""

from dataclasses import dataclass
import hashlib
import re
from typing import Literal, Sequence

from drain3 import TemplateMiner
from drain3.masking import MaskingInstruction
from drain3.template_miner_config import TemplateMinerConfig

LogFormat = Literal["auto", "hdfs", "linux", "generic", "raw"]

# Matches Loghub HDFS raw lines: "<Date> <Time> <Pid> <Level> <Component>: <Content>"
_HDFS_HEADER_RE = re.compile(
    r"^\d+\s+\d+\s+\d+\s+[A-Za-z]+\s+[^:]+:\s+(?P<content>.*)$"
)
# Matches Loghub Linux raw lines: "<Month> <Day> <Time> <Host> <Component>[<Pid>]: <Content>"
_LINUX_HEADER_RE = re.compile(
    r"^[A-Z][a-z]{2}\s+\d+\s+\d{2}:\d{2}:\d{2}\s+\S+\s+[^\[:]+?(?:\[\d+\])?:\s+(?P<content>.*)$"
)
# Matches standard ISO-8601 prefix: "2026-12-12T01:02:11Z ERROR svc: ..."
_GENERIC_HEADER_RE = re.compile(
    r"^\d{4}-\d{2}-\d{2}[T\s]\d{2}:\d{2}:\d{2}(?:[.,]\d+)?(?:Z|[+-]\d{2}:?\d{2})?\s+"
    r"(?:TRACE|DEBUG|INFO|WARN|WARNING|ERROR|FATAL|CRITICAL)\s+(?P<content>.*)$"
)


def extract_log_content(raw_line: str, *, log_format: LogFormat = "auto") -> str:
    """Strip standard log timestamp/severity headers before Drain tokenization."""
    stripped = raw_line.strip()
    if log_format == "raw":
        return stripped
    if log_format in ("hdfs", "auto"):
        m = _HDFS_HEADER_RE.match(stripped)
        if m:
            return m.group("content").strip()
    if log_format in ("linux", "auto"):
        m = _LINUX_HEADER_RE.match(stripped)
        if m:
            return m.group("content").strip()
    if log_format in ("generic", "auto"):
        m = _GENERIC_HEADER_RE.match(stripped)
        if m:
            return m.group("content").strip()
    return stripped


def normalize_template(template: str) -> str:
    """Normalize Drain template whitespace and consecutive mask formatting."""
    return " ".join(template.strip().split())


def compute_template_id(template: str) -> str:
    """Return a worker-independent deterministic 16-char SHA-256 template ID."""
    canonical = normalize_template(template)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]


@dataclass(frozen=True)
class ParsedLogEvent:
    """Structured output for a single parsed log line."""

    content: str
    template_id: str
    template: str
    change_type: str


def _build_default_config(*, depth: int = 4, sim_th: float = 0.4) -> TemplateMinerConfig:
    cfg = TemplateMinerConfig()
    cfg.drain_depth = depth
    cfg.drain_sim_th = sim_th
    cfg.drain_max_children = 100
    cfg.drain_extra_delimiters = ["_", "=", ":", ",", ";", "[", "]", "(", ")"]
    cfg.mask_prefix = "<"
    cfg.mask_suffix = ">"
    cfg.masking_instructions = [
        MaskingInstruction(r"blk_-?\d+", "*"),
        MaskingInstruction(r"/?\d{1,3}(?:\.\d{1,3}){3}(?::\d+)?", "*"),
        MaskingInstruction(r"\b0x[0-9a-fA-F]+\b", "*"),
        MaskingInstruction(r"(?<=[^A-Za-z])[+-]?\d+(?:\.\d+)?\b", "*"),
    ]
    return cfg


class DrainLogParser:
    """Stateless-ID wrapper over Drain3 so all workers derive identical template IDs."""

    def __init__(
        self,
        *,
        log_format: LogFormat = "auto",
        depth: int = 4,
        sim_th: float = 0.4,
    ) -> None:
        self._log_format = log_format
        self._miner = TemplateMiner(config=_build_default_config(depth=depth, sim_th=sim_th))

    def parse_line(self, raw_line: str) -> ParsedLogEvent:
        """Parse one raw log line and emit a deterministic SHA-256 template_id."""
        content = extract_log_content(raw_line, log_format=self._log_format)
        res = self._miner.add_log_message(content)
        template = normalize_template(str(res["template_mined"]))
        template_id = compute_template_id(template)
        return ParsedLogEvent(
            content=content,
            template_id=template_id,
            template=template,
            change_type=str(res.get("change_type", "none")),
        )

    def parse_batch(self, raw_logs: Sequence[str]) -> list[ParsedLogEvent]:
        """Parse a sequence of raw log lines in order."""
        return [self.parse_line(line) for line in raw_logs]
