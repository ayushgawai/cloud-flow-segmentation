variable "kubeconfig" {
  type    = string
  default = "~/.kube/config"
}
variable "kube_context" {
  type        = string
  description = "Kubeconfig context for the target cluster"
}
variable "namespace" {
  type    = string
  default = "cloud-flow"
}
variable "image_repository" {
  type = string
}
variable "image_tag" {
  type = string
}
variable "existing_secret" {
  type    = string
  default = "cloud-flow-credentials"
}
variable "kafka_brokers" {
  type = string
}
variable "kafka_topic" {
  type    = string
  default = "flows"
}
variable "kafka_group" {
  type    = string
  default = "flow-workers"
}
variable "kafka_partitions" {
  type    = number
  default = 6
}
variable "kafka_replication_factor" {
  type    = number
  default = 1
}
variable "create_topic" {
  type    = bool
  default = true
}
variable "monitoring_enabled" {
  type    = bool
  default = false
}
variable "monitoring_labels" {
  type    = map(string)
  default = {}
}
