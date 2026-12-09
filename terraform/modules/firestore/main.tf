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

resource "google_project_service" "firestore" {
  project = var.project
  service = "firestore.googleapis.com"

  # Leave the API on when the stack is destroyed. Re-enabling it is not
  # instantaneous, so a destroy followed by an apply -- which is what every
  # integration run does -- would race the database creation below against API
  # enablement propagation.
  disable_on_destroy = false
}

resource "google_firestore_database" "datastore_mode_database" {
  project = var.project

  name = "(default)"

  location_id = var.region
  type        = "DATASTORE_MODE"

  # Do not remove. The provider default is "ABANDON", which drops the database
  # from Terraform state but leaves it in the project, so the next apply fails
  # because "(default)" already exists. Only "DELETE" makes destroy-then-apply
  # work, and that is the cycle every integration run performs.
  deletion_policy = "DELETE"

  depends_on = [google_project_service.firestore]
}