/**
 * Thought Machine Infrastructure POC
 * Root Terraform configuration - GCP Banking Platform
 *
 * Provisions:
 * - GKE cluster (multi-zone, production-grade)
 * - Cloud SQL Postgres (HA with read replica)
 * - Pub/Sub topics for banking event streaming
 * - GCS bucket for Terraform remote state
 * - IAM Workload Identity bindings
 */

terraform {
  required_version = ">= 1.5.0"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 5.0"
    }
    kubernetes = {
      source  = "hashicorp/kubernetes"
      version = "~> 2.27"
    }
  }

  backend "gcs" {
    bucket = "tm-infra-poc-tfstate"
    prefix = "terraform/state"
  }
}

provider "google" {
  project = var.project_id
  region  = var.region
}

# ─────────────────────────────────────────────
# GKE Cluster
# ─────────────────────────────────────────────
module "gke" {
  source = "./modules/gke"

  project_id   = var.project_id
  region       = var.region
  cluster_name = var.cluster_name
  node_count   = var.node_count
  machine_type = var.machine_type

  enable_workload_identity = true
  enable_shielded_nodes    = true

  labels = {
    environment = var.environment
    managed_by  = "terraform"
    team        = "infrastructure"
  }
}

# ─────────────────────────────────────────────
# Cloud SQL (Postgres HA)
# ─────────────────────────────────────────────
resource "google_sql_database_instance" "banking_db" {
  name             = "${var.cluster_name}-postgres"
  database_version = "POSTGRES_15"
  region           = var.region

  settings {
    tier              = "db-custom-4-15360"
    availability_type = "REGIONAL"  # HA

    backup_configuration {
      enabled                        = true
      point_in_time_recovery_enabled = true
      backup_retention_settings {
        retained_backups = 7
      }
    }

    database_flags {
      name  = "max_connections"
      value = "500"
    }

    ip_configuration {
      ipv4_enabled    = false
      private_network = module.gke.vpc_self_link
    }

    insights_config {
      query_insights_enabled = true
    }
  }

  deletion_protection = var.environment == "production" ? true : false
}

resource "google_sql_database" "banking" {
  name     = "banking"
  instance = google_sql_database_instance.banking_db.name
}

# Read replica for analytics/reporting queries
resource "google_sql_database_instance" "banking_db_replica" {
  name                 = "${var.cluster_name}-postgres-replica"
  database_version     = "POSTGRES_15"
  region               = var.replica_region
  master_instance_name = google_sql_database_instance.banking_db.name

  replica_configuration {
    failover_target = false
  }

  settings {
    tier              = "db-custom-2-7680"
    availability_type = "ZONAL"
  }
}

# ─────────────────────────────────────────────
# Pub/Sub Topics (Banking Event Streaming)
# ─────────────────────────────────────────────
module "pubsub_transactions" {
  source = "./modules/pubsub"

  project_id = var.project_id
  topic_name = "banking-transactions"
  labels = {
    environment = var.environment
    domain      = "payments"
  }

  message_retention_duration = "604800s"  # 7 days
  subscriptions = [
    {
      name                 = "transaction-processor"
      ack_deadline_seconds = 60
      enable_dead_letter   = true
    },
    {
      name                 = "audit-logger"
      ack_deadline_seconds = 120
      enable_dead_letter   = false
    }
  ]
}

module "pubsub_account_events" {
  source = "./modules/pubsub"

  project_id = var.project_id
  topic_name = "account-events"
  labels = {
    environment = var.environment
    domain      = "accounts"
  }

  message_retention_duration = "259200s"  # 3 days
  subscriptions = [
    {
      name                 = "account-sync"
      ack_deadline_seconds = 30
      enable_dead_letter   = true
    }
  ]
}

# ─────────────────────────────────────────────
# GCS bucket for TF state (if not pre-existing)
# ─────────────────────────────────────────────
resource "google_storage_bucket" "tfstate" {
  name          = "tm-infra-poc-tfstate"
  location      = var.region
  force_destroy = false

  versioning {
    enabled = true
  }

  lifecycle_rule {
    condition {
      num_newer_versions = 10
    }
    action {
      type = "Delete"
    }
  }
}

# ─────────────────────────────────────────────
# Workload Identity — banking-core SA
# ─────────────────────────────────────────────
resource "google_service_account" "banking_core" {
  account_id   = "banking-core-sa"
  display_name = "Banking Core Workload Identity SA"
}

resource "google_project_iam_member" "banking_core_cloudsql" {
  project = var.project_id
  role    = "roles/cloudsql.client"
  member  = "serviceAccount:${google_service_account.banking_core.email}"
}

resource "google_project_iam_member" "banking_core_pubsub" {
  project = var.project_id
  role    = "roles/pubsub.publisher"
  member  = "serviceAccount:${google_service_account.banking_core.email}"
}

resource "google_service_account_iam_member" "workload_identity" {
  service_account_id = google_service_account.banking_core.name
  role               = "roles/iam.workloadIdentityUser"
  member             = "serviceAccount:${var.project_id}.svc.id.goog[banking-core/banking-core-sa]"
}
