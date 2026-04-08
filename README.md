# Typeform Staff Data Platform Engineer POC

Demonstrates data platform engineering with Terraform/Terragrunt IaC, Kafka streaming pipelines, OpenTelemetry observability, ML model monitoring (Arize AI), and FinOps cost optimization.

## Architecture

```
┌──────────────────────────────────────────────────────────────────┐
│              Data Platform on Kubernetes                          │
│  ┌─────────────┐  ┌─────────────┐  ┌────────────────────────┐   │
│  │  Kafka      │→ │  Stream     │  │  OTEL + Arize AI       │   │
│  │  Streaming  │  │  Processor  │  │  Observability         │   │
│  │  Pipeline   │  │  (Python)   │  │  + ML Monitoring       │   │
│  └─────────────┘  └─────────────┘  └────────────────────────┘   │
│                        ↓                                          │
│              Terraform/Terragrunt Infrastructure                  │
│              FinOps Cost Controls | Multi-env Workspaces         │
└──────────────────────────────────────────────────────────────────┘
```

## Tech Stack

- **Kafka**: Streaming pipeline for form submission events
- **Python**: Stream processor with OTEL instrumentation and ML drift detection
- **Terraform + Terragrunt**: Multi-environment IaC with DRY module composition
- **OpenTelemetry**: Traces, metrics, and logs for data pipeline observability
- **Arize AI**: ML model monitoring and data drift detection
- **FinOps**: Cost tagging, budget alerts, and rightsizing automation

## Running Tests

```bash
cd tests && pip install pytest && pytest test_data_platform.py -v
```
