variable "project_id" {
  description = "GCP project ID"
  type        = string
}

variable "topic_name" {
  description = "Pub/Sub topic name"
  type        = string
}

variable "labels" {
  description = "Resource labels"
  type        = map(string)
  default     = {}
}

variable "message_retention_duration" {
  description = "How long to retain undelivered messages (seconds string)"
  type        = string
  default     = "604800s"
}

variable "subscriptions" {
  description = "List of subscription configurations"
  type = list(object({
    name                 = string
    ack_deadline_seconds = number
    enable_dead_letter   = bool
  }))
  default = []
}
