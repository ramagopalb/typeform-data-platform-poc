terraform {
  required_version = ">= 1.5.0"
  required_providers {
    kubernetes = {
      source  = "hashicorp/kubernetes"
      version = "~> 2.0"
    }
  }
}

module "kafka_pipeline" {
  source      = "./modules/kafka-pipeline"
  namespace   = var.namespace
  environment = var.environment
  topic_count = var.topic_count
}

module "observability" {
  source      = "./modules/observability"
  namespace   = var.namespace
  environment = var.environment
}

# FinOps cost tags and budget config map
resource "kubernetes_config_map" "finops_config" {
  metadata {
    name      = "finops-cost-config"
    namespace = var.namespace
    labels = {
      managed-by  = "terraform"
      environment = var.environment
    }
  }
  data = {
    "cost_center"          = "data-platform"
    "team"                 = "platform-engineering"
    "monthly_budget_usd"   = "5000"
    "alert_threshold_pct"  = "80"
    "rightsizing_enabled"  = "true"
    "spot_instance_ratio"  = "0.7"
  }
}

# Terragrunt-compatible workspace config
resource "kubernetes_config_map" "workspace_config" {
  metadata {
    name      = "terragrunt-workspace-config"
    namespace = var.namespace
  }
  data = {
    "workspace"     = var.environment
    "remote_state"  = "s3://typeform-tfstate-${var.environment}"
    "lock_table"    = "typeform-tf-locks-${var.environment}"
  }
}

variable "namespace" {
  type    = string
  default = "data-platform"
}

variable "environment" {
  type    = string
  default = "poc"
}

variable "topic_count" {
  type    = number
  default = 5
}
