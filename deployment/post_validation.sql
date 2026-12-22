-- =============================================================================
-- Tenant post-validation — run by deploy_all.py after every deploy, for the
-- staging schema (staging flow step 3) and the target (step 6). Any error fails
-- the run; on the target that triggers the automatic restore of the pre-promotion backup.
-- Variables: &{VAR_DATABASE_NAME} &{VAR_SCHEMA_NAME} &{VAR_SOURCE_SCHEMA_NAME} &{VAR_WAREHOUSE_NAME}
--            &{VAR_AGENT_NAME} &{VAR_SKILLS_STAGE_NAME} &{VAR_ENVIRONMENT_NAME} &{VAR_DEPLOY_TIMESTAMP}
--
-- deploy_all.py already verifies every skill file landed on the stage; this
-- checks the objects the agent binds to.
-- =============================================================================

EXECUTE IMMEDIATE $$
DECLARE
  no_agent EXCEPTION (-20101, 'post-validation: agent &{VAR_AGENT_NAME} not found in &{VAR_DATABASE_NAME}.&{VAR_SCHEMA_NAME}');
  no_sv    EXCEPTION (-20102, 'post-validation: no semantic views in &{VAR_DATABASE_NAME}.&{VAR_SCHEMA_NAME}');
BEGIN
  SHOW AGENTS LIKE '&{VAR_AGENT_NAME}' IN SCHEMA &{VAR_DATABASE_NAME}.&{VAR_SCHEMA_NAME};
  IF ((SELECT COUNT(*) FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))) = 0) THEN
    RAISE no_agent;
  END IF;

  SHOW SEMANTIC VIEWS IN SCHEMA &{VAR_DATABASE_NAME}.&{VAR_SCHEMA_NAME};
  IF ((SELECT COUNT(*) FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))) = 0) THEN
    RAISE no_sv;
  END IF;

  -- Add use-case checks here, e.g. expected Cortex Search services:
  -- SHOW CORTEX SEARCH SERVICES LIKE 'FINANCE_DOCS' IN SCHEMA &{VAR_DATABASE_NAME}.&{VAR_SCHEMA_NAME};

  RETURN 'post-validation passed for &{VAR_DATABASE_NAME}.&{VAR_SCHEMA_NAME}';
END;
$$;
