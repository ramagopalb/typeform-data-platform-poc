"""
Tests for Typeform Staff Data Platform Engineer POC
"""
import os
import sys
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "platform"))
from stream_processor import (
    FormSubmissionEvent, ProcessingMetrics, DriftReport, FinOpsCostRecord,
    StreamProcessor, detect_data_drift, evaluate_finops_budget, validate_terragrunt_config,
)

TERRAFORM_ROOT = os.path.join(os.path.dirname(__file__), "..", "terraform")


# ── Terraform structure tests ─────────────────────────────────────────────

def test_terraform_main_exists():
    assert os.path.isfile(os.path.join(TERRAFORM_ROOT, "main.tf"))

def test_kafka_pipeline_module_exists():
    assert os.path.isfile(os.path.join(TERRAFORM_ROOT, "modules", "kafka-pipeline", "main.tf"))

def test_observability_module_exists():
    assert os.path.isfile(os.path.join(TERRAFORM_ROOT, "modules", "observability", "main.tf"))

def test_terraform_defines_finops_config():
    content = open(os.path.join(TERRAFORM_ROOT, "main.tf")).read()
    assert "finops" in content.lower()

def test_terraform_defines_terragrunt_workspace():
    content = open(os.path.join(TERRAFORM_ROOT, "main.tf")).read()
    assert "terragrunt" in content.lower()

def test_kafka_module_has_replication_factor():
    content = open(os.path.join(TERRAFORM_ROOT, "modules", "kafka-pipeline", "main.tf")).read()
    assert "REPLICATION_FACTOR" in content or "replication_factor" in content.lower()

def test_kafka_module_has_health_probes():
    content = open(os.path.join(TERRAFORM_ROOT, "modules", "kafka-pipeline", "main.tf")).read()
    assert "liveness_probe" in content
    assert "readiness_probe" in content

def test_observability_module_has_otel_collector():
    content = open(os.path.join(TERRAFORM_ROOT, "modules", "observability", "main.tf")).read()
    assert "otel-collector" in content or "opentelemetry" in content.lower()

def test_observability_module_has_arize_config():
    content = open(os.path.join(TERRAFORM_ROOT, "modules", "observability", "main.tf")).read()
    assert "arize" in content.lower()


# ── Stream processor tests ────────────────────────────────────────────────

def _make_event(form_id="f1", submission_id="s1", answers=None):
    return FormSubmissionEvent(
        form_id=form_id,
        submission_id=submission_id,
        respondent_id="r1",
        answers=answers or {"q1": "yes", "q2": "no"},
        timestamp=1700000000.0,
        topic="form-submissions",
        partition=0,
        offset=100,
    )

def test_processor_counts_events():
    metrics = ProcessingMetrics()
    proc = StreamProcessor(metrics)
    proc.process(_make_event())
    assert metrics.events_processed == 1
    assert metrics.events_failed == 0

def test_processor_records_latency():
    metrics = ProcessingMetrics()
    proc = StreamProcessor(metrics)
    proc.process(_make_event())
    assert len(metrics.processing_latency_ms) == 1
    assert metrics.avg_latency_ms >= 0

def test_processor_batch_processes_all():
    metrics = ProcessingMetrics()
    proc = StreamProcessor(metrics)
    events = [_make_event(submission_id=str(i)) for i in range(5)]
    results = proc.process_batch(events)
    assert len(results) == 5
    assert metrics.events_processed == 5

def test_processor_result_has_answer_count():
    metrics = ProcessingMetrics()
    proc = StreamProcessor(metrics)
    result = proc.process(_make_event(answers={"q1": "a", "q2": "b", "q3": "c"}))
    assert result["answer_count"] == 3

def test_p99_latency_computed():
    metrics = ProcessingMetrics()
    metrics.processing_latency_ms = [1.0, 2.0, 3.0, 100.0]
    assert metrics.p99_latency_ms >= 3.0


# ── Data drift detection tests ────────────────────────────────────────────

def test_no_drift_on_identical_distributions():
    baseline = [1.0, 2.0, 3.0, 4.0, 5.0]
    current = [1.0, 2.0, 3.0, 4.0, 5.0]
    report = detect_data_drift(baseline, current, "response_time")
    assert not report.alert
    assert report.drift_score == 0.0

def test_significant_drift_triggers_alert():
    baseline = [10.0, 10.0, 10.0]
    current = [20.0, 20.0, 20.0]  # 100% mean shift
    report = detect_data_drift(baseline, current, "completion_rate")
    assert report.alert
    assert report.drift_score > 0.15

def test_drift_report_has_correct_means():
    baseline = [2.0, 4.0]
    current = [6.0, 8.0]
    report = detect_data_drift(baseline, current, "answer_length")
    assert report.baseline_mean == 3.0
    assert report.current_mean == 7.0

def test_empty_baseline_returns_no_alert():
    report = detect_data_drift([], [1.0, 2.0], "feature")
    assert not report.alert


# ── FinOps budget tests ───────────────────────────────────────────────────

def test_under_budget_no_alerts():
    records = [FinOpsCostRecord("kafka", "data-platform", 1000.0, 5000.0)]
    result = evaluate_finops_budget(records)
    assert result["over_budget_count"] == 0

def test_over_budget_generates_alert():
    records = [FinOpsCostRecord("kafka", "data-platform", 6000.0, 5000.0)]
    result = evaluate_finops_budget(records)
    assert result["over_budget_count"] == 1
    assert len(result["alerts"]) == 1

def test_near_budget_threshold_generates_warning():
    records = [FinOpsCostRecord("kafka", "data-platform", 4500.0, 5000.0)]  # 90%
    result = evaluate_finops_budget(records)
    assert any("warning" in a or "utilization_pct" in a for a in result["alerts"])

def test_total_cost_summed_correctly():
    records = [
        FinOpsCostRecord("kafka", "ns", 1000.0, 5000.0),
        FinOpsCostRecord("otel", "ns", 500.0, 2000.0),
    ]
    result = evaluate_finops_budget(records)
    assert result["total_cost_usd"] == 1500.0


# ── Terragrunt config tests ───────────────────────────────────────────────

def test_valid_terragrunt_config_passes():
    config = {"workspace": "staging", "remote_state": "s3://typeform-tfstate-staging", "lock_table": "tf-locks"}
    valid, errors = validate_terragrunt_config(config)
    assert valid
    assert len(errors) == 0

def test_missing_workspace_fails():
    config = {"remote_state": "s3://bucket", "lock_table": "table"}
    valid, errors = validate_terragrunt_config(config)
    assert not valid
    assert any("workspace" in e for e in errors)

def test_non_s3_remote_state_fails():
    config = {"workspace": "dev", "remote_state": "gcs://bucket", "lock_table": "table"}
    valid, errors = validate_terragrunt_config(config)
    assert not valid
    assert any("S3" in e or "s3" in e for e in errors)


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
