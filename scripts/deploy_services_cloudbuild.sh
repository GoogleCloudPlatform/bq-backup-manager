#!/bin/bash

#
# /*
#  * Copyright 2023 Google LLC
#  *
#  * Licensed under the Apache License, Version 2.0 (the "License");
#  * you may not use this file except in compliance with the License.
#  * You may obtain a copy of the License at
#  *
#  *     https://www.apache.org/licenses/LICENSE-2.0
#  *
#  * Unless required by applicable law or agreed to in writing, software
#  * distributed under the License is distributed on an "AS IS" BASIS,
#  * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  * See the License for the specific language governing permissions and
#  * limitations under the License.
#  */
#

# exit script when errors occur
set -e



cd services

# Projects created after mid-2024 have no legacy Cloud Build service account,
# and a submit that names none is rejected before the build starts. Set
# CLOUDBUILD_SERVICE_ACCOUNT to the account builds should run as; a build
# account also needs its own logs bucket, hence the buckets behaviour flag.
SA_ARGS=()
if [[ -n "${CLOUDBUILD_SERVICE_ACCOUNT:-}" ]]; then
  SA_ARGS=(
    --service-account "projects/${PROJECT_ID}/serviceAccounts/${CLOUDBUILD_SERVICE_ACCOUNT}"
    --default-buckets-behavior regional-user-owned-bucket
  )
fi

gcloud builds submit \
--project $PROJECT_ID \
--region $COMPUTE_REGION \
--config cloudbuild.yaml \
"${SA_ARGS[@]}" \
--substitutions _DISPATCHER_IMAGE=${DISPATCHER_IMAGE},_CONFIGURATOR_IMAGE=${CONFIGURATOR_IMAGE},_SNAPSHOTER_BQ_IMAGE=${SNAPSHOTER_BQ_IMAGE},_SNAPSHOTER_GCS_IMAGE=${SNAPSHOTER_GCS_IMAGE},_TAGGER_IMAGE=${TAGGER_IMAGE}




