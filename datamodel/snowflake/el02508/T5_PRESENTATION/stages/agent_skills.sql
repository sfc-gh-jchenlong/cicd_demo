-- Agent skill stage. Files are uploaded from skills/ by deploy_all.py,
-- one folder per skill: @&{VAR_DATABASE_NAME}.&{VAR_SCHEMA_NAME}.AGENT_SKILLS/<skill>/...
CREATE STAGE IF NOT EXISTS &{VAR_DATABASE_NAME}.&{VAR_SCHEMA_NAME}.AGENT_SKILLS
  DIRECTORY = (ENABLE = TRUE)
  ENCRYPTION = (TYPE = 'SNOWFLAKE_SSE')
  COMMENT = 'Use-case specific agent skills (deployed from Git; commit SHA is the version)';
