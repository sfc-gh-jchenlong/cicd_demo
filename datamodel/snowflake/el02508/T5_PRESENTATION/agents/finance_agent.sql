-- =============================================================================
-- Deploy: FINANCE_AGENT (idempotent, preserves observability logs)
-- =============================================================================
-- Pattern: CREATE IF NOT EXISTS (first deploy) + ALTER LIVE VERSION (every deploy)
--          + COMMIT (publish to DEFAULT so Cowork picks up changes)
-- Variables: &{VAR_DATABASE_NAME}, &{VAR_SCHEMA_NAME}, &{VAR_WAREHOUSE_NAME}, &{VAR_DEPLOY_TIMESTAMP}
-- =============================================================================

-- Step 1: Create agent shell if it does not exist yet
CREATE AGENT IF NOT EXISTS &{VAR_DATABASE_NAME}.&{VAR_SCHEMA_NAME}.FINANCE_AGENT
  COMMENT = 'Amaysim Finance Agent - assists with revenue and expense analytics'
  PROFILE = '{}'
  FROM SPECIFICATION
$$
models:
  orchestration: "claude-sonnet-5"
tools:
  - tool_spec:
      type: "cortex_analyst_text_to_sql"
      name: "Analyst1"
      description: "Placeholder for initial creation"
tool_resources:
  Analyst1:
    execution_environment:
      type: "warehouse"
      warehouse: "&{VAR_WAREHOUSE_NAME}"
    semantic_view: "&{VAR_DATABASE_NAME}.&{VAR_SCHEMA_NAME}.FINANCE_SEMANTIC_VIEW"
$$;

-- Step 2: Ensure live version exists (no-op on first deploy, recreates after previous COMMIT)
EXECUTE IMMEDIATE
$$
BEGIN
  ALTER AGENT &{VAR_DATABASE_NAME}.&{VAR_SCHEMA_NAME}.FINANCE_AGENT ADD LIVE VERSION FROM LAST;
EXCEPTION
  WHEN OTHER THEN NULL;
END;
$$;

-- Step 3: Update the live version spec (preserves logs and history)
ALTER AGENT &{VAR_DATABASE_NAME}.&{VAR_SCHEMA_NAME}.FINANCE_AGENT
  MODIFY LIVE VERSION SET SPECIFICATION =
$$
models:
  orchestration: "claude-sonnet-5"
orchestration: {}
instructions:
  response: "You are the Amaysim Finance Agent. You help the finance team analyse\
    \ revenue, expenses, ARPU, and subscriber metrics across business units. Provide\
    \ data-driven insights with specific numbers and time periods."
  orchestration: "Use Analyst1 for all data questions about revenue, expenses, ARPU,\
    \ subscribers, and business unit performance."
  sample_questions:
    - question: "What is total revenue by business unit this quarter?"
    - question: "Which business unit has the highest ARPU?"
    - question: "What are the biggest expense categories?"
    - question: "How has subscriber count changed over time?"
tools:
  - tool_spec:
      type: "cortex_analyst_text_to_sql"
      name: "Analyst1"
      description: "Converts natural language questions about revenue, expenses, ARPU,\
        \ and subscriber metrics into SQL queries"
tool_resources:
  Analyst1:
    execution_environment:
      type: "warehouse"
      warehouse: "&{VAR_WAREHOUSE_NAME}"
    semantic_view: "&{VAR_DATABASE_NAME}.&{VAR_SCHEMA_NAME}.FINANCE_SEMANTIC_VIEW"
$$;

-- Step 4: Commit the live version so Cowork/DEFAULT picks up the changes
ALTER AGENT &{VAR_DATABASE_NAME}.&{VAR_SCHEMA_NAME}.FINANCE_AGENT COMMIT
  COMMENT = 'Deployed by CI pipeline at &{VAR_DEPLOY_TIMESTAMP}';

-- Step 5: Ensure DEFAULT points to the latest committed version
-- (no-op when DEFAULT already tracks LAST; fixes the case where it was pinned explicitly)
ALTER AGENT &{VAR_DATABASE_NAME}.&{VAR_SCHEMA_NAME}.FINANCE_AGENT SET DEFAULT_VERSION = 'LAST';

-- Step 6: Recreate live version (so the Snowsight edit page doesn't error)
ALTER AGENT &{VAR_DATABASE_NAME}.&{VAR_SCHEMA_NAME}.FINANCE_AGENT ADD LIVE VERSION FROM LAST;

-- Step 7: Update agent comment
ALTER AGENT &{VAR_DATABASE_NAME}.&{VAR_SCHEMA_NAME}.FINANCE_AGENT SET
  COMMENT = 'Amaysim Finance Agent - assists with revenue and expense analytics';
