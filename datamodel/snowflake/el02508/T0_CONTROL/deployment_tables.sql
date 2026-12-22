-- =============================================================================
-- Deployment control objects in the control schema, deployed by the pipeline
-- on every run (IF NOT EXISTS, so existing rows / files are kept):
--   DEPLOYMENT_HISTORY  one row per promotion, for every agent in the schema
--                       (written by backup_target.sql / tag_version.sql /
--                       rollback.sql)
--   DEPLOY_BACKUPS      pre-promotion snapshots + generated restore scripts,
--                       under @DEPLOY_BACKUPS/<database>/<schema>/<deploy_id>/
--
-- The pipeline expects exactly these names and columns.
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS &{VAR_ENVIRONMENT_NAME}_T0_CONTROL.&{VAR_CONTROL_SCHEMA_NAME};

CREATE TABLE IF NOT EXISTS &{VAR_ENVIRONMENT_NAME}_T0_CONTROL.&{VAR_CONTROL_SCHEMA_NAME}.DEPLOYMENT_HISTORY (
  deploy_id         STRING,
  env               STRING,
  target_database   STRING,          -- where the agent stack was promoted
  target_schema     STRING,
  agent_name        STRING,
  git_sha           STRING,
  actor             STRING,
  eval_status       STRING,          -- PASS | SKIPPED
  status            STRING,          -- BACKED_UP | PROMOTED | FAILED | ROLLED_BACK
  previous_version  STRING,          -- agent DEFAULT version before this deploy
  new_version       STRING,          -- agent version created by this deploy
  backup_path       STRING,
  snapshot          VARIANT,         -- object inventory before this deploy
  message           STRING,
  created_at        TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP(),
  updated_at        TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE STAGE IF NOT EXISTS &{VAR_ENVIRONMENT_NAME}_T0_CONTROL.&{VAR_CONTROL_SCHEMA_NAME}.DEPLOY_BACKUPS
  DIRECTORY = (ENABLE = TRUE)
  ENCRYPTION = (TYPE = 'SNOWFLAKE_SSE')
  COMMENT = 'Pre-promotion snapshots + generated restore scripts';
