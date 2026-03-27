output "topic_name" {
  description = "Pub/Sub topic name"
  value       = google_pubsub_topic.main.name
}

output "topic_id" {
  description = "Pub/Sub topic ID"
  value       = google_pubsub_topic.main.id
}

output "dead_letter_topic_name" {
  description = "Dead letter topic name"
  value       = google_pubsub_topic.dead_letter.name
}

output "subscription_names" {
  description = "List of subscription names"
  value       = [for sub in google_pubsub_subscription.subscriptions : sub.name]
}
