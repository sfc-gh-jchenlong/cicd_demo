-- =============================================================================
-- Tenant pre-validation — run by the central snowflake-deployment-actions action (pre-validate step)
-- (validate_agents.py) before anything is deployed. Any error fails the run.
-- Variables: &{VAR_DATABASE_NAME} &{VAR_SCHEMA_NAME} &{VAR_SOURCE_SCHEMA_NAME} &{VAR_WAREHOUSE_NAME}
--            &{VAR_AGENT_NAME} &{VAR_SKILLS_STAGE_NAME} &{VAR_ENVIRONMENT_NAME}
-- (&{VAR_SCHEMA_NAME} is the target schema, or the staging schema on a first deploy)
--
-- Checks that the data the semantic views read from is in place. Add the
-- tables your semantic views reference to source_tables.
-- =============================================================================

EXECUTE IMMEDIATE $$
DECLARE
  missing_source EXCEPTION (-20001, 'pre-validation: source schema &{VAR_DATABASE_NAME}.&{VAR_SOURCE_SCHEMA_NAME} not found');
  empty_source   EXCEPTION (-20002, 'pre-validation: a required source table is missing or empty (see query history)');
  source_tables  ARRAY DEFAULT ARRAY_CONSTRUCT('MONTHLY_REVENUE', 'MONTHLY_EXPENSES');   -- e.g. ARRAY_CONSTRUCT('MONTHLY_REVENUE', 'BUDGET')
  n              INTEGER;
  tbl            STRING;
BEGIN
  SHOW SCHEMAS LIKE '&{VAR_SOURCE_SCHEMA_NAME}' IN DATABASE &{VAR_DATABASE_NAME};
  IF ((SELECT COUNT(*) FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))) = 0) THEN
    RAISE missing_source;
  END IF;

  FOR i IN 1 TO ARRAY_SIZE(source_tables) DO
    tbl := source_tables[i - 1]::STRING;
    SELECT COALESCE(MAX(row_count), 0) INTO :n
      FROM &{VAR_DATABASE_NAME}.INFORMATION_SCHEMA.TABLES
     WHERE table_schema = '&{VAR_SOURCE_SCHEMA_NAME}' AND table_name = :tbl;
    IF (n = 0) THEN
      RAISE empty_source;
    END IF;
  END FOR;

  RETURN 'pre-validation passed for &{VAR_ENVIRONMENT_NAME}';
END;
$$;
