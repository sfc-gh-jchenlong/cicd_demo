-- =============================================================================
-- Evaluation control objects in the control schema, deployed by the pipeline on
-- every run (IF NOT EXISTS, so existing rows / files are kept):
--   EVAL_QUESTIONS   question text, expected answer and question type, per agent;
--                    the env's eval datasets are built from it
--   EVAL_RESULTS     one row per gate run (PASS | FAIL | SKIPPED), written by
--                    eval_gate.py
--   EVAL_CONFIG      holds eval_config.yaml for this env (uploaded by the
--                    agent/eval owner; the CI/CD role only needs READ)
--   EVAL_RUN_CONFIG  per-run evaluation YAML written by eval_gate.py
--
-- The pipeline expects exactly these names and columns.
--
-- The eval dataset itself is created once from EVAL_QUESTIONS (filtered on
-- agent_name; Snowsight Evaluations tab, or an evaluation YAML with a `dataset:`
-- block) and named in eval_config.yaml (`dataset:`). The gate never creates
-- datasets: a new question set is a new dataset, switched to by uploading an
-- updated eval_config.yaml. Keep EVAL_QUESTIONS in step with the dataset: the
-- gate joins scores back to it on the question text to group them by question type.
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS &{VAR_ENVIRONMENT_NAME}_T0_CONTROL.&{VAR_CONTROL_SCHEMA_NAME};

CREATE TABLE IF NOT EXISTS &{VAR_ENVIRONMENT_NAME}_T0_CONTROL.&{VAR_CONTROL_SCHEMA_NAME}.EVAL_QUESTIONS (
  agent_name    STRING,    -- agent the question belongs to
  input_query   STRING,    -- the question; one category per distinct question
  ground_truth  VARIANT,   -- {"ground_truth_output": "..."} for answer_correctness
  category      STRING,    -- question type: easy | medium | hard (keys of `thresholds`)
  owner         STRING,
  updated_at    TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE TABLE IF NOT EXISTS &{VAR_ENVIRONMENT_NAME}_T0_CONTROL.&{VAR_CONTROL_SCHEMA_NAME}.EVAL_RESULTS (
  run_id        STRING,
  env           STRING,
  agent_name    STRING,
  dataset       STRING,    -- eval dataset used
  git_sha       STRING,
  actor         STRING,
  status        STRING,    -- PASS | FAIL | SKIPPED
  config_md5    STRING,    -- MD5 of eval_config.yaml used
  scores        VARIANT,   -- per question type: score, questions, threshold, passed
  run_at        TIMESTAMP_LTZ
);

CREATE STAGE IF NOT EXISTS &{VAR_ENVIRONMENT_NAME}_T0_CONTROL.&{VAR_CONTROL_SCHEMA_NAME}.EVAL_CONFIG
  DIRECTORY = (ENABLE = TRUE)
  ENCRYPTION = (TYPE = 'SNOWFLAKE_SSE');

CREATE STAGE IF NOT EXISTS &{VAR_ENVIRONMENT_NAME}_T0_CONTROL.&{VAR_CONTROL_SCHEMA_NAME}.EVAL_RUN_CONFIG
  ENCRYPTION = (TYPE = 'SNOWFLAKE_SSE');
