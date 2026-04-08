# OpenTelemetry Collector deployment
resource "kubernetes_deployment" "otel_collector" {
  metadata {
    name      = "otel-collector"
    namespace = var.namespace
  }

  spec {
    replicas = 2

    selector {
      match_labels = {
        app = "otel-collector"
      }
    }

    template {
      metadata {
        labels = {
          app = "otel-collector"
        }
      }

      spec {
        container {
          name  = "otel-collector"
          image = "otel/opentelemetry-collector-contrib:latest"

          port {
            container_port = 4317
            name           = "grpc"
          }
          port {
            container_port = 4318
            name           = "http"
          }
          port {
            container_port = 8888
            name           = "metrics"
          }

          resources {
            requests = {
              cpu    = "200m"
              memory = "256Mi"
            }
            limits = {
              cpu    = "1"
              memory = "1Gi"
            }
          }

          liveness_probe {
            http_get {
              path = "/"
              port = 13133
            }
            initial_delay_seconds = 30
            period_seconds        = 15
          }

          readiness_probe {
            http_get {
              path = "/"
              port = 13133
            }
            initial_delay_seconds = 10
            period_seconds        = 5
          }
        }
      }
    }
  }
}

# Arize AI model monitoring config
resource "kubernetes_config_map" "arize_config" {
  metadata {
    name      = "arize-ai-config"
    namespace = var.namespace
  }
  data = {
    "arize_space_key"       = "typeform-data-platform"
    "drift_threshold"       = "0.15"
    "monitoring_enabled"    = "true"
    "alert_channels"        = "slack,pagerduty"
    "model_version"         = "v1"
    "prediction_logging"    = "true"
  }
}

resource "kubernetes_service" "otel_collector" {
  metadata {
    name      = "otel-collector"
    namespace = var.namespace
  }
  spec {
    selector = { app = "otel-collector" }
    port {
      name = "grpc"
      port = 4317
    }
    port {
      name = "http"
      port = 4318
    }
    type = "ClusterIP"
  }
}

variable "namespace" { type = string }
variable "environment" { type = string }
