resource "kubernetes_namespace" "data_platform" {
  metadata {
    name = var.namespace
    labels = {
      managed-by  = "terraform"
      environment = var.environment
    }
  }
}

resource "kubernetes_stateful_set" "kafka" {
  metadata {
    name      = "kafka"
    namespace = kubernetes_namespace.data_platform.metadata[0].name
  }

  spec {
    service_name = "kafka"
    replicas     = var.topic_count > 3 ? 3 : var.topic_count

    selector {
      match_labels = {
        app = "kafka"
      }
    }

    template {
      metadata {
        labels = {
          app = "kafka"
        }
        annotations = {
          "prometheus.io/scrape" = "true"
          "prometheus.io/port"   = "9308"
        }
      }

      spec {
        container {
          name  = "kafka"
          image = "confluentinc/cp-kafka:7.5.0"

          env {
            name  = "KAFKA_NUM_PARTITIONS"
            value = tostring(var.topic_count * 4)
          }
          env {
            name  = "KAFKA_DEFAULT_REPLICATION_FACTOR"
            value = "3"
          }
          env {
            name  = "KAFKA_LOG_RETENTION_HOURS"
            value = "72"
          }
          env {
            name  = "KAFKA_COMPRESSION_TYPE"
            value = "lz4"
          }

          port {
            container_port = 9092
            name           = "kafka"
          }

          resources {
            requests = {
              cpu    = "500m"
              memory = "2Gi"
            }
            limits = {
              cpu    = "2"
              memory = "6Gi"
            }
          }

          liveness_probe {
            tcp_socket {
              port = 9092
            }
            initial_delay_seconds = 30
            period_seconds        = 15
          }

          readiness_probe {
            tcp_socket {
              port = 9092
            }
            initial_delay_seconds = 15
            period_seconds        = 10
          }
        }

        container {
          name  = "kafka-exporter"
          image = "danielqsj/kafka-exporter:latest"
          port {
            container_port = 9308
            name           = "metrics"
          }
        }
      }
    }

    volume_claim_template {
      metadata {
        name = "kafka-data"
      }
      spec {
        access_modes = ["ReadWriteOnce"]
        resources {
          requests = {
            storage = "50Gi"
          }
        }
      }
    }
  }
}

resource "kubernetes_service" "kafka" {
  metadata {
    name      = "kafka"
    namespace = kubernetes_namespace.data_platform.metadata[0].name
  }
  spec {
    selector = { app = "kafka" }
    port {
      name = "kafka"
      port = 9092
    }
    cluster_ip = "None"
  }
}

variable "namespace" { type = string }
variable "environment" { type = string }
variable "topic_count" { type = number }
