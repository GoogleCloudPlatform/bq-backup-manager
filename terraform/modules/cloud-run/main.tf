#
#  Copyright 2023 Google LLC
#
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

locals {
  # Part of the revision name below, so it has to be a valid DNS label: no
  # colons, no separators beyond the dash Cloud Run already allows.
  timestamp = formatdate("YYYYMMDDhhmmss", timestamp())
}

resource "google_cloud_run_v2_service" "service" {
  project  = var.project
  name     = var.service_name
  location = var.region

  # The services are reached only by their PubSub push subscriptions and by
  # Cloud Scheduler, both of which arrive over Google's internal path, so the
  # public ingress is closed.
  ingress = "INGRESS_TRAFFIC_INTERNAL_ONLY"

  # The v1 resource had no equivalent, so the default of true would newly break
  # a 'terraform destroy' of a deployment, with an error that does not explain
  # itself. Teardown stays the operator's decision, as it was before.
  deletion_protection = false

  labels = var.common_labels

  template {
    # Images are deployed by tag (":latest" in the default configuration), so
    # the service definition is identical from one apply to the next and
    # nothing would be redeployed. Naming the revision after the current time
    # makes every apply a new revision, which is what picks up a new image.
    # The v1 module did this with a throwaway TERRAFORM_UPDATED_AT environment
    # variable; v2 lets the revision name carry it instead, so no fake variable
    # reaches the container.
    revision = "${var.service_name}-${local.timestamp}"

    timeout         = "${var.timeout_seconds}s"
    service_account = var.service_account_email

    max_instance_request_concurrency = var.max_requests_per_container

    scaling {
      max_instance_count = var.max_containers
    }

    # Direct VPC egress: the instance gets an interface on the subnet itself,
    # rather than routing through a Serverless VPC Access connector. ALL_TRAFFIC
    # keeps every outbound request inside the VPC, where the private DNS zone
    # and the egress firewall rules confine it to restricted.googleapis.com.
    vpc_access {
      egress = "ALL_TRAFFIC"

      network_interfaces {
        network    = var.vpc_network
        subnetwork = var.vpc_subnetwork
      }
    }

    containers {
      image = var.service_image

      resources {
        limits = {
          memory = var.max_memory
          cpu    = var.max_cpu
        }

        # CPU is allocated during requests only, which is what the v1 resource
        # did: it set no run.googleapis.com/cpu-throttling annotation, so it
        # took the throttled default. In v2 that default only holds while
        # "resources" is absent, and setting limits above turns it off, so it
        # has to be asked for by name. Leaving it out would bill all five
        # services for CPU while they sit idle between scheduled runs.
        cpu_idle = true
      }

      dynamic "env" {
        for_each = var.environment_variables
        content {
          name  = env.value["name"]
          value = env.value["value"]
        }
      }
    }
  }

  traffic {
    type    = "TRAFFIC_TARGET_ALLOCATION_TYPE_LATEST"
    percent = 100
  }
}

### Service X Tasks SA must be able to invoke Service X  ####
resource "google_cloud_run_v2_service_iam_member" "sa_invoker" {

  project  = google_cloud_run_v2_service.service.project
  location = google_cloud_run_v2_service.service.location
  name     = google_cloud_run_v2_service.service.name
  role     = "roles/run.invoker"
  member   = "serviceAccount:${var.invoker_service_account_email}"
}
