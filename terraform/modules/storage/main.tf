# Um bucket por zona do lake. Separar por camada simplifica permissão (quem lê
# diamond não precisa enxergar landing) e política de retenção.

locals {
  layers = {
    landing   = { retention_days = 30, nearline_after_days = null }
    bronze    = { retention_days = null, nearline_after_days = 30 }
    silver    = { retention_days = null, nearline_after_days = 90 }
    warehouse = { retention_days = null, nearline_after_days = null }
  }
}

resource "google_storage_bucket" "layer" {
  for_each = local.layers

  name                        = "${var.prefix}-${each.key}"
  project                     = var.project_id
  location                    = var.location
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = var.force_destroy

  # O arquivo DuckDB é sobrescrito a cada carga: versionamento dá ponto de restauração.
  versioning {
    enabled = each.key == "warehouse"
  }

  dynamic "lifecycle_rule" {
    for_each = each.value.retention_days == null ? [] : [each.value.retention_days]
    content {
      condition { age = lifecycle_rule.value }
      action { type = "Delete" }
    }
  }

  dynamic "lifecycle_rule" {
    for_each = each.value.nearline_after_days == null ? [] : [each.value.nearline_after_days]
    content {
      condition { age = lifecycle_rule.value }
      action {
        type          = "SetStorageClass"
        storage_class = "NEARLINE"
      }
    }
  }

  dynamic "lifecycle_rule" {
    for_each = each.key == "warehouse" ? [1] : []
    content {
      condition { num_newer_versions = 10 }
      action { type = "Delete" }
    }
  }

  labels = merge(var.labels, { layer = each.key })
}
