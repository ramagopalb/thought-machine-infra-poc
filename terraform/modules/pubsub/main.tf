/**
 * Pub/Sub Module
 * Creates a Pub/Sub topic with subscriptions for banking event streaming
 */

resource "google_pubsub_topic" "main" {
  name    = var.topic_name
  project = var.project_id
  labels  = var.labels

  message_retention_duration = var.message_retention_duration

  schema_settings {
    schema   = "projects/${var.project_id}/schemas/${var.topic_name}-schema"
    encoding = "JSON"
  }
}

resource "google_pubsub_topic" "dead_letter" {
  name    = "${var.topic_name}-dead-letter"
  project = var.project_id
  labels  = var.labels
}

resource "google_pubsub_subscription" "subscriptions" {
  for_each = { for sub in var.subscriptions : sub.name => sub }

  name    = each.value.name
  topic   = google_pubsub_topic.main.name
  project = var.project_id

  ack_deadline_seconds = each.value.ack_deadline_seconds

  retry_policy {
    minimum_backoff = "10s"
    maximum_backoff = "600s"
  }

  dynamic "dead_letter_policy" {
    for_each = each.value.enable_dead_letter ? [1] : []
    content {
      dead_letter_topic     = google_pubsub_topic.dead_letter.id
      max_delivery_attempts = 5
    }
  }

  expiration_policy {
    ttl = ""  # Never expire
  }

  enable_message_ordering = false
}
