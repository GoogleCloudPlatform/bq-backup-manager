# Terraform variables for a stack the integration test can assert against.
#
# This is not just a sample configuration. The test asserts which policy level
# resolved for each fixture table, so a deployment under test has to carry a
# fallback policy shaped like this one. See README.md, "Contract with the
# deployment".
#
# A template: render_tfvars.sh substitutes the ${...} placeholders from the
# BQBM_* environment and writes a .tfvars file, which .gitignore excludes.
# It names no project, region or account -- those arrive from the environment.

project        = "${BQBM_PROJECT_ID}"
compute_region = "${BQBM_COMPUTE_REGION}"
data_region    = "${BQBM_DATA_REGION}"

terraform_service_account = "${BQBM_TF_SERVICE_ACCOUNT}@${BQBM_PROJECT_ID}.iam.gserviceaccount.com"

# Let destroy_stack.sh remove the results dataset and the log table it holds.
# The default is true, which is right for a deployment whose run history
# matters; a test stack that is created and destroyed within the hour has no
# history worth protecting. Terraform reads this at destroy time from what the
# apply recorded in state, so the deploy has to carry it too, not just the
# destroy.
results_dataset_deletion_protection = false

dispatcher_service_image     = "${BQBM_DISPATCHER_IMAGE}"
configurator_service_image   = "${BQBM_CONFIGURATOR_IMAGE}"
snapshoter_bq_service_image  = "${BQBM_SNAPSHOTER_BQ_IMAGE}"
snapshoter_gcs_service_image = "${BQBM_SNAPSHOTER_GCS_IMAGE}"
tagger_service_image         = "${BQBM_TAGGER_IMAGE}"

# Terraform requires at least one scheduler, but a development environment that
# is left deployed should not be able to spend money on its own. So this one is
# a dry run, scoped to the test dataset, and fires once a day.
#
# The integration test does not use it: it publishes to the dispatcher topic
# directly, which is both faster and lets each phase choose its own flags.
schedulers = [
  {
    name    = "heart_beat"
    cron    = "0 4 * * *"
    payload = {
      is_force_run = false
      is_dry_run   = true

      folders_include_list  = []
      projects_include_list = []
      projects_exclude_list = []
      datasets_include_list = ["${BQBM_PROJECT_ID}.${BQBM_TEST_DATASET}", "${BQBM_PROJECT_ID}.${BQBM_TEST_DATASET_SCOPED}"]
      datasets_exclude_list = []
      tables_include_list   = []
      tables_exclude_list   = ["regex:.*_test$"]
    }
  }
]

# Fixture backup_cron values are yearly ("0 0 0 1 1 *" -- 00:00:00 on 1 January).
# The cron phase asserts that a table backed up moments ago is not yet due, and
# any shorter schedule has a window where that is false: a 6-hourly cron run at
# 11:59 is genuinely due again at 12:00. A yearly cron makes the assertion
# deterministic without weakening it, because a table whose state was never
# persisted has a null last_backup_at and is treated as due regardless of cron.
fallback_policy = {
  "default_policy" : {
    "backup_cron" : "0 0 0 1 1 *",
    "backup_method" : "Both",

    # Deliberately 0, not the 7 the upstream example uses. A table created
    # moments ago has no time travel history seven days back, so every snapshot
    # of a freshly seeded test fixture would fail.
    "backup_time_travel_offset_days" : "0",

    "backup_storage_project" : "${BQBM_PROJECT_ID}",
    "backup_operation_project" : "${BQBM_PROJECT_ID}",

    "bq_snapshot_expiration_days" : "1",
    "bq_snapshot_storage_dataset" : "${BQBM_BACKUP_DATASET}",

    "gcs_snapshot_storage_location" : "gs://${BQBM_BACKUP_BUCKET}/",
    "gcs_snapshot_format" : "AVRO_SNAPPY",
    "gcs_avro_use_logical_types" : true
  },

  # No folder or project override, deliberately. Resolution is
  # table > dataset > project > folder > default, so adding either would shadow
  # default_policy and make the default level unobservable in the integration
  # test. Parsing of all five levels is covered by FallbackBackupPolicyTest.
  "folder_overrides" : {},
  "project_overrides" : {},

  # Dataset level, and the only fixture that asks for BigQuery snapshots alone.
  "dataset_overrides" : {
    "${BQBM_PROJECT_ID}.${BQBM_TEST_DATASET_SCOPED}" : {
      "backup_cron" : "0 0 0 1 1 *",
      "backup_method" : "BigQuery Snapshot",
      "backup_time_travel_offset_days" : "0",
      "backup_storage_project" : "${BQBM_PROJECT_ID}",
      "backup_operation_project" : "${BQBM_PROJECT_ID}",
      "bq_snapshot_expiration_days" : "1",
      "bq_snapshot_storage_dataset" : "${BQBM_BACKUP_DATASET}"
    }
  },

  # Table level, and the only fixture that asks for GCS exports alone.
  "table_overrides" : {
    "${BQBM_PROJECT_ID}.${BQBM_TEST_DATASET}.${BQBM_TABLE_TABLE_OVERRIDE}" : {
      "backup_cron" : "0 0 0 1 1 *",
      "backup_method" : "GCS Snapshot",
      "backup_time_travel_offset_days" : "0",
      "backup_storage_project" : "${BQBM_PROJECT_ID}",
      "backup_operation_project" : "${BQBM_PROJECT_ID}",
      "gcs_snapshot_storage_location" : "gs://${BQBM_BACKUP_BUCKET}/",
      "gcs_snapshot_format" : "AVRO_SNAPPY",
      "gcs_avro_use_logical_types" : true
    }
  }
}

# The default policy already names this project as the backup operation project,
# so main.tf derives it and nothing extra is needed here.
additional_backup_operation_projects = []
