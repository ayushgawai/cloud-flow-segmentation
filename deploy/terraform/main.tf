terraform {
  required_version = ">= 1.5.0"
  required_providers {
    helm = {
      source  = "hashicorp/helm"
      version = "~> 2.17.0"
    }
  }
}

provider "helm" {
  kubernetes {
    config_path    = pathexpand(var.kubeconfig)
    config_context = var.kube_context
  }
}

resource "helm_release" "cloud_flow" {
  name      = "cloud-flow"
  chart     = "${path.module}/../helm/cloud-flow"
  namespace = var.namespace
  atomic    = true
  timeout   = 420

  values = [yamlencode({
    image          = { repository = var.image_repository, tag = var.image_tag }
    existingSecret = var.existing_secret
    kafka = {
      brokers           = var.kafka_brokers
      partitions        = var.kafka_partitions
      replicationFactor = var.kafka_replication_factor
      createTopic       = var.create_topic
      topic             = var.kafka_topic
      group             = var.kafka_group
    }
    monitoring = { enabled = var.monitoring_enabled, labels = var.monitoring_labels }
  })]
}
