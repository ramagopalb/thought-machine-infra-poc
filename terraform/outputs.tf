output "gke_cluster_name" {
  description = "GKE cluster name"
  value       = module.gke.cluster_name
}

output "gke_cluster_endpoint" {
  description = "GKE cluster API endpoint"
  value       = module.gke.cluster_endpoint
  sensitive   = true
}

output "cloud_sql_instance_name" {
  description = "Cloud SQL primary instance name"
  value       = google_sql_database_instance.banking_db.name
}

output "cloud_sql_private_ip" {
  description = "Cloud SQL private IP address"
  value       = google_sql_database_instance.banking_db.private_ip_address
  sensitive   = true
}

output "pubsub_transactions_topic" {
  description = "Pub/Sub transactions topic name"
  value       = module.pubsub_transactions.topic_name
}

output "pubsub_account_events_topic" {
  description = "Pub/Sub account events topic name"
  value       = module.pubsub_account_events.topic_name
}

output "banking_core_sa_email" {
  description = "Banking core workload identity service account email"
  value       = google_service_account.banking_core.email
}
