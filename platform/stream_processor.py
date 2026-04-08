"""
Stream Processor — Typeform Staff Data Platform Engineer POC

Demonstrates Kafka stream processing with OpenTelemetry instrumentation,
data drift detection (Arize AI pattern), and FinOps cost tracking.
"""
from __future__ import annotations

import time
import statistics
from dataclasses import dataclass, field
from typing import Any, Callable


@dataclass
class FormSubmissionEvent:
    """A Typeform form submission event from Kafka."""
    form_id: str
    submission_id: str
    respondent_id: str
    answers: dict[str, Any]
    timestamp: float
    topic: str
    partition: int
    offset: int


@dataclass
class ProcessingMetrics:
    """OpenTelemetry-style processing metrics."""
    events_processed: int = 0
    events_failed: int = 0
    processing_latency_ms: list[float] = field(default_factory=list)
    drift_alerts: int = 0

    @property
    def avg_latency_ms(self) -> float:
        if not self.processing_latency_ms:
            return 0.0
        return statistics.mean(self.processing_latency_ms)

    @property
    def p99_latency_ms(self) -> float:
        if not self.processing_latency_ms:
            return 0.0
        sorted_vals = sorted(self.processing_latency_ms)
        idx = int(len(sorted_vals) * 0.99)
        return sorted_vals[min(idx, len(sorted_vals) - 1)]


@dataclass
class DriftReport:
    """Arize AI-style data drift detection report."""
    feature: str
    baseline_mean: float
    current_mean: float
    drift_score: float
    alert: bool
    threshold: float = 0.15


@dataclass
class FinOpsCostRecord:
    """FinOps cost tracking record for data pipeline resources."""
    resource_type: str
    namespace: str
    cost_usd: float
    budget_usd: float
    tags: dict[str, str] = field(default_factory=dict)

    @property
    def utilization_pct(self) -> float:
        if self.budget_usd <= 0:
            return 0.0
        return (self.cost_usd / self.budget_usd) * 100.0

    @property
    def over_budget(self) -> bool:
        return self.cost_usd > self.budget_usd


class StreamProcessor:
    """Processes Typeform submission events from Kafka with OTEL instrumentation."""

    def __init__(self, metrics: ProcessingMetrics, transform_fn: Callable | None = None):
        self.metrics = metrics
        self.transform_fn = transform_fn
        self._processed: list[dict[str, Any]] = []

    def process(self, event: FormSubmissionEvent) -> dict[str, Any]:
        """Process a single form submission event."""
        start = time.monotonic()
        try:
            result = {
                "form_id": event.form_id,
                "submission_id": event.submission_id,
                "answer_count": len(event.answers),
                "processed_at": time.time(),
            }
            if self.transform_fn:
                result = self.transform_fn(event, result)
            self.metrics.events_processed += 1
            self._processed.append(result)
            return result
        except Exception:
            self.metrics.events_failed += 1
            raise
        finally:
            elapsed_ms = (time.monotonic() - start) * 1000
            self.metrics.processing_latency_ms.append(elapsed_ms)

    def process_batch(self, events: list[FormSubmissionEvent]) -> list[dict[str, Any]]:
        """Process a batch of events."""
        return [self.process(e) for e in events]


def detect_data_drift(
    baseline: list[float],
    current: list[float],
    feature: str,
    threshold: float = 0.15,
) -> DriftReport:
    """Detect data drift using mean shift (simplified PSI proxy)."""
    if not baseline or not current:
        return DriftReport(feature=feature, baseline_mean=0.0, current_mean=0.0,
                           drift_score=0.0, alert=False, threshold=threshold)
    b_mean = statistics.mean(baseline)
    c_mean = statistics.mean(current)
    if b_mean == 0:
        drift_score = abs(c_mean)
    else:
        drift_score = abs((c_mean - b_mean) / b_mean)
    return DriftReport(
        feature=feature,
        baseline_mean=b_mean,
        current_mean=c_mean,
        drift_score=drift_score,
        alert=drift_score > threshold,
        threshold=threshold,
    )


def evaluate_finops_budget(records: list[FinOpsCostRecord]) -> dict[str, Any]:
    """Evaluate FinOps budget utilization and generate alerts."""
    alerts = []
    total_cost = sum(r.cost_usd for r in records)
    total_budget = sum(r.budget_usd for r in records)

    for record in records:
        if record.over_budget:
            alerts.append({
                "resource": record.resource_type,
                "namespace": record.namespace,
                "overage_usd": round(record.cost_usd - record.budget_usd, 2),
                "utilization_pct": round(record.utilization_pct, 1),
            })
        elif record.utilization_pct > 80:
            alerts.append({
                "resource": record.resource_type,
                "namespace": record.namespace,
                "warning": f"Budget {record.utilization_pct:.1f}% utilized",
                "utilization_pct": round(record.utilization_pct, 1),
            })

    return {
        "total_cost_usd": round(total_cost, 2),
        "total_budget_usd": round(total_budget, 2),
        "overall_utilization_pct": round((total_cost / total_budget * 100) if total_budget > 0 else 0, 1),
        "alerts": alerts,
        "over_budget_count": sum(1 for r in records if r.over_budget),
    }


def validate_terragrunt_config(config: dict[str, Any]) -> tuple[bool, list[str]]:
    """Validate a Terragrunt workspace configuration."""
    errors = []
    required_keys = ["workspace", "remote_state", "lock_table"]
    for key in required_keys:
        if key not in config:
            errors.append(f"Missing required Terragrunt config key: {key}")

    if "remote_state" in config and not config["remote_state"].startswith("s3://"):
        errors.append("remote_state must be an S3 URI (s3://...)")

    if "workspace" in config and config["workspace"] not in ("dev", "staging", "production", "poc"):
        errors.append(f"Unknown workspace: {config['workspace']}")

    return len(errors) == 0, errors
