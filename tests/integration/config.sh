#!/bin/bash
#
# Configuration contract for the integration test.
#
# The harness knows nothing about any particular environment. Everything it
# needs arrives through BQBM_* environment variables, so the same scripts run
# against a developer sandbox, a CI project, or a staging deployment.
#
# Only BQBM_PROJECT_ID is mandatory. Every other value defaults to what
# terraform/variables.tf would produce for that project, so a standard
# deployment needs no further configuration.
#
# Source it, don't execute it.

# --- Required -----------------------------------------------------------------
#
# Nothing in this file names a project, organisation, billing account or user.
# This repository is public; those values belong in the caller's shell, in a
# gitignored env file, or in CI secrets.

: "${BQBM_PROJECT_ID:?BQBM_PROJECT_ID must be set to the project hosting the deployment}"

# --- Deployment layout --------------------------------------------------------
# Defaults mirror terraform/variables.tf. Override only if the deployment under
# test renamed something.

export BQBM_COMPUTE_REGION="${BQBM_COMPUTE_REGION:-europe-west1}"
export BQBM_DATA_REGION="${BQBM_DATA_REGION:-europe-west1}"

export BQBM_RESULTS_DATASET="${BQBM_RESULTS_DATASET:-bq_backup_manager}"
export BQBM_POLICIES_BUCKET="${BQBM_POLICIES_BUCKET:-${BQBM_PROJECT_ID}-bq-backup-manager-policies}"
# Only destroy_stack.sh needs this one: the services write flag files to it, and
# a bucket with objects in it blocks a terraform destroy.
export BQBM_FLAGS_BUCKET="${BQBM_FLAGS_BUCKET:-${BQBM_PROJECT_ID}-bq-backup-manager-flags}"
export BQBM_DISPATCHER_TOPIC="${BQBM_DISPATCHER_TOPIC:-dispatcher_topic}"

export BQBM_SERVICE_DISPATCHER="${BQBM_SERVICE_DISPATCHER:-s1-dispatcher}"
export BQBM_SERVICE_CONFIGURATOR="${BQBM_SERVICE_CONFIGURATOR:-s2-configurator}"
export BQBM_SERVICE_SNAPSHOTER_BQ="${BQBM_SERVICE_SNAPSHOTER_BQ:-s3-snapshoter-bq}"
export BQBM_SERVICE_SNAPSHOTER_GCS="${BQBM_SERVICE_SNAPSHOTER_GCS:-s3-snapshoter-gcs}"
export BQBM_SERVICE_TAGGER="${BQBM_SERVICE_TAGGER:-s4-tagger}"

# --- Backup destinations ------------------------------------------------------
# Not Terraform-managed (see "Assumptions" in the README), so the caller must
# have created these and pointed the deployment's fallback policy at them.

export BQBM_BACKUP_DATASET="${BQBM_BACKUP_DATASET:-bqbm_backups}"
export BQBM_BACKUP_BUCKET="${BQBM_BACKUP_BUCKET:-${BQBM_PROJECT_ID}-bqbm-backups}"

# --- Test fixtures ------------------------------------------------------------
# Two datasets, because observing a dataset-level policy override requires a
# dataset that the override does not cover.

export BQBM_TEST_DATASET="${BQBM_TEST_DATASET:-bqbm_test_source}"
export BQBM_TEST_DATASET_SCOPED="${BQBM_TEST_DATASET_SCOPED:-bqbm_test_ds_override}"

export BQBM_TABLE_DEFAULT="${BQBM_TABLE_DEFAULT:-t_default}"
export BQBM_TABLE_TABLE_OVERRIDE="${BQBM_TABLE_TABLE_OVERRIDE:-t_table_override}"
export BQBM_TABLE_MANUAL="${BQBM_TABLE_MANUAL:-t_manual}"
export BQBM_TABLE_EXCLUDED="${BQBM_TABLE_EXCLUDED:-t_excluded_test}"
export BQBM_TABLE_DATASET_SCOPED="${BQBM_TABLE_DATASET_SCOPED:-t_dataset_scoped}"

# Tables the scan scope should reach and not exclude. Keep in step with the
# fixtures above and with the fallback policy the deployment was given.
export BQBM_EXPECTED_DISPATCHED="${BQBM_EXPECTED_DISPATCHED:-4}"

# Regex handed to the dispatcher's exclusion list. Must match BQBM_TABLE_EXCLUDED
# and nothing else.
export BQBM_EXCLUDE_REGEX="${BQBM_EXCLUDE_REGEX:-regex:.*_test\$}"

# --- Timeouts -----------------------------------------------------------------
# The reporting views are fed by a log sink, and the GCS export path is
# asynchronous (export job -> Cloud Logging -> sink -> Tagger). Both are slower
# and more variable under CI load than on a workstation.

export BQBM_RUN_APPEAR_TIMEOUT="${BQBM_RUN_APPEAR_TIMEOUT:-420}"
export BQBM_RUN_COMPLETE_TIMEOUT="${BQBM_RUN_COMPLETE_TIMEOUT:-900}"
export BQBM_POLL_INTERVAL="${BQBM_POLL_INTERVAL:-20}"

# --- Output -------------------------------------------------------------------

# Write a JUnit XML report here for CI test reporters. Unset means no report.
export BQBM_JUNIT_OUT="${BQBM_JUNIT_OUT:-}"

# --- Deployment ---------------------------------------------------------------
# Only render_tfvars.sh and destroy_stack.sh need these; querying an existing
# deployment does not.

export BQBM_TF_SERVICE_ACCOUNT="${BQBM_TF_SERVICE_ACCOUNT:-bq-backup-mgr-terraform}"

# Terraform's remote state, as scripts/deploy_terraform.sh and the deploy step
# in .github/workflows/integration.yml configure it. destroy_stack.sh has to
# point at the same state, or it would destroy nothing.
export BQBM_STATE_BUCKET="${BQBM_STATE_BUCKET:-${BQBM_PROJECT_ID}-bq-backup-mgr}"
export BQBM_STATE_PREFIX="${BQBM_STATE_PREFIX:-terraform-state}"

export BQBM_DOCKER_REPO="${BQBM_DOCKER_REPO:-docker-repo}"
export BQBM_IMAGE_TAG="${BQBM_IMAGE_TAG:-latest}"

_img="${BQBM_COMPUTE_REGION}-docker.pkg.dev/${BQBM_PROJECT_ID}/${BQBM_DOCKER_REPO}"
export BQBM_DISPATCHER_IMAGE="${BQBM_DISPATCHER_IMAGE:-${_img}/bqsm-dispatcher-service:${BQBM_IMAGE_TAG}}"
export BQBM_CONFIGURATOR_IMAGE="${BQBM_CONFIGURATOR_IMAGE:-${_img}/bqsm-configurator-service:${BQBM_IMAGE_TAG}}"
export BQBM_SNAPSHOTER_BQ_IMAGE="${BQBM_SNAPSHOTER_BQ_IMAGE:-${_img}/bqsm-snapshoter-bq-service:${BQBM_IMAGE_TAG}}"
export BQBM_SNAPSHOTER_GCS_IMAGE="${BQBM_SNAPSHOTER_GCS_IMAGE:-${_img}/bqsm-snapshoter-gcs-service:${BQBM_IMAGE_TAG}}"
export BQBM_TAGGER_IMAGE="${BQBM_TAGGER_IMAGE:-${_img}/bqsm-tagger-service:${BQBM_IMAGE_TAG}}"

# --- Warm-up ------------------------------------------------------------------
#
# Discard one dry run before asserting anything. The first requests through a
# freshly created Serverless VPC connector fail with
# "403 VPC network mapping unavailable" while routing propagates, which fails
# assertions for a reason unrelated to the code under test.
#
# Worth enabling whenever the test runs straight after a deploy, which is
# always the case in CI. Off by default because against an already-running
# stack it only costs a minute.
export BQBM_WARMUP="${BQBM_WARMUP:-false}"

# --- Derived ------------------------------------------------------------------

fq() { echo "${BQBM_PROJECT_ID}.$1.$2"; }

export FQ_DEFAULT="$(fq "${BQBM_TEST_DATASET}" "${BQBM_TABLE_DEFAULT}")"
export FQ_TABLE_OVERRIDE="$(fq "${BQBM_TEST_DATASET}" "${BQBM_TABLE_TABLE_OVERRIDE}")"
export FQ_MANUAL="$(fq "${BQBM_TEST_DATASET}" "${BQBM_TABLE_MANUAL}")"
export FQ_EXCLUDED="$(fq "${BQBM_TEST_DATASET}" "${BQBM_TABLE_EXCLUDED}")"
export FQ_DATASET_SCOPED="$(fq "${BQBM_TEST_DATASET_SCOPED}" "${BQBM_TABLE_DATASET_SCOPED}")"
