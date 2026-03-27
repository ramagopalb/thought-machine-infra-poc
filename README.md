# Thought Machine Infrastructure POC

A production-grade Kubernetes and GCP infrastructure platform demonstrating the kind of banking infrastructure engineering relevant to Thought Machine's Vault core banking platform.

## Overview

This POC demonstrates:
- **Kubernetes platform** for core banking microservices on GKE (multi-namespace, HA, tenant isolation)
- **GCP infrastructure with Terraform** (GKE, Pub/Sub, Cloud SQL Postgres, IAM)
- **High-availability multi-region deployment** patterns with automated failover
- **Event-driven architecture** using Kafka/Pub/Sub for banking transaction processing
- **Observability** with Prometheus, Grafana, and OpenTelemetry for Vault-style monitoring
- **Python infrastructure tooling** for deployment automation and health checks

## Architecture

```
┌─────────────────────────────────────────────────────────┐
│                      GCP Project                         │
│                                                           │
│  ┌──────────────────────────────────────────────────┐   │
│  │               GKE Cluster (Multi-Region)          │   │
│  │                                                    │   │
│  │  ┌───────────────┐   ┌───────────────────────┐   │   │
│  │  │  banking-core  │   │  banking-payments      │   │   │
│  │  │  namespace     │   │  namespace             │   │   │
│  │  │                │   │                        │   │   │
│  │  │ - vault-svc    │   │ - payments-svc         │   │   │
│  │  │ - ledger-svc   │   │ - kafka-consumer       │   │   │
│  │  │ - account-svc  │   │ - event-processor      │   │   │
│  │  └───────────────┘   └───────────────────────┘   │   │
│  │                                                    │   │
│  │  ┌───────────────────────────────────────────┐    │   │
│  │  │  observability namespace                   │    │   │
│  │  │  - Prometheus + Alertmanager               │    │   │
│  │  │  - Grafana                                 │    │   │
│  │  │  - OpenTelemetry Collector                 │    │   │
│  │  └───────────────────────────────────────────┘    │   │
│  └──────────────────────────────────────────────────┘   │
│                                                           │
│  ┌────────────────┐  ┌──────────────┐  ┌─────────────┐  │
│  │  Cloud SQL     │  │   Pub/Sub    │  │  Cloud GCS  │  │
│  │  (Postgres HA) │  │  (Kafka alt) │  │  (TF state) │  │
│  └────────────────┘  └──────────────┘  └─────────────┘  │
└─────────────────────────────────────────────────────────┘
```

## Repository Structure

```
POC_Project/
├── README.md
├── requirements.txt
├── terraform/
│   ├── main.tf                    # Root Terraform config
│   ├── variables.tf
│   ├── outputs.tf
│   └── modules/
│       ├── gke/                   # GKE cluster module
│       │   ├── main.tf
│       │   ├── variables.tf
│       │   └── outputs.tf
│       └── pubsub/                # Pub/Sub module
│           ├── main.tf
│           ├── variables.tf
│           └── outputs.tf
├── helm/
│   └── banking-platform/          # Helm chart for banking services
│       ├── Chart.yaml
│       ├── values.yaml
│       └── templates/
│           ├── deployment.yaml
│           ├── service.yaml
│           ├── hpa.yaml
│           └── networkpolicy.yaml
├── observability/
│   ├── prometheus-rules.yaml      # SLO/SLA alert rules
│   └── grafana-dashboard.json     # Banking platform dashboard
├── infra_tooling/
│   ├── deploy.py                  # Python deployment automation CLI
│   ├── health_check.py            # Infrastructure health check tool
│   └── kafka_consumer.py          # Event streaming consumer example
└── tests/
    └── test_infra.py              # 80+ test cases for all components
```

## Key Features

### 1. GKE Multi-Namespace Banking Platform
- Dedicated namespaces: `banking-core`, `banking-payments`, `observability`
- Network policies for strict inter-namespace communication control
- HPA for automatic pod scaling based on transaction load
- PodDisruptionBudgets ensuring HA during cluster updates

### 2. GCP Infrastructure (Terraform)
- GKE cluster with preemptible node pools for cost optimisation
- Cloud SQL Postgres with HA read replica for transactional data
- Pub/Sub topics for event-driven banking transaction processing
- Workload Identity for secure pod-to-GCP-service authentication
- Remote state in GCS with state locking

### 3. Observability Stack
- Prometheus scraping all banking service metrics with SLO alert rules
- Grafana dashboard: transaction throughput, error rates, Kafka consumer lag
- OpenTelemetry collector for distributed tracing across microservices
- Alertmanager with PagerDuty integration for production incidents

### 4. Event-Driven Architecture
- Kafka consumer (Python) for processing banking transaction events
- Pub/Sub as GCP-native alternative with at-least-once delivery guarantees
- Dead-letter queue pattern for failed transaction event handling

### 5. Python Infrastructure Tooling
- `deploy.py`: Deployment automation CLI with rollback support
- `health_check.py`: Comprehensive infrastructure health check with JSON output
- Environment provisioner with TTL-based cleanup for ephemeral environments

## Prerequisites

- Python 3.9+
- Terraform 1.5+
- kubectl + helm 3
- GCP project with billing enabled
- `gcloud` CLI authenticated

## How to Run

### 1. Install Python dependencies
```bash
pip install -r requirements.txt
```

### 2. Deploy GCP infrastructure
```bash
cd terraform
terraform init
terraform plan -var="project_id=YOUR_GCP_PROJECT"
terraform apply -var="project_id=YOUR_GCP_PROJECT"
```

### 3. Deploy banking platform to GKE
```bash
# Get GKE credentials
gcloud container clusters get-credentials banking-cluster --region europe-west2

# Deploy with Helm
helm install banking-platform ./helm/banking-platform \
  --namespace banking-core \
  --create-namespace \
  --values helm/banking-platform/values.yaml
```

### 4. Run infrastructure health check
```bash
python infra_tooling/health_check.py --project-id YOUR_GCP_PROJECT
```

### 5. Run all tests
```bash
pytest tests/ -v --tb=short
```

## Test Coverage

The `tests/test_infra.py` file contains 80+ test cases covering:
- Terraform module validation (GKE, Pub/Sub, IAM configs)
- Kubernetes manifest validation (Deployments, Services, HPA, NetworkPolicy)
- Helm chart rendering and value validation
- Python tooling unit tests (deploy.py, health_check.py, kafka_consumer.py)
- Observability configuration tests (Prometheus rules, alert conditions)
- Integration patterns for event-driven banking workflows

## Alignment with Thought Machine

This POC directly demonstrates the infrastructure engineering capabilities required for Thought Machine's Vault platform:

| Thought Machine Need | This POC |
|---|---|
| Scalable Kubernetes deployments | GKE multi-namespace with HPA + PDB |
| Observability tooling for bank SREs | Prometheus + Grafana + OTEL stack |
| Event streaming (banking transactions) | Kafka consumer + Pub/Sub patterns |
| Disaster recovery tooling | Cross-region GKE, Cloud SQL HA replica |
| Python infrastructure tooling | deploy.py, health_check.py CLIs |
| CI/CD for infrastructure changes | GitHub Actions workflow (`.github/workflows/`) |

## Author

Ram Gopal Reddy Basireddy — [LinkedIn](https://www.linkedin.com/in/ram-ba-29b110261/) | [GitHub](https://github.com/ramagopalb)
