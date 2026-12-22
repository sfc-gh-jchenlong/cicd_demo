-- =============================================================================
-- Semantic view deploy template — rendered once per semantic_views/*.yml by
-- render_semantic_views.py (called from deploy_all.py).
-- Variables: &{VAR_DATABASE_NAME} &{VAR_SCHEMA_NAME} &{VAR_SOURCE_SCHEMA_NAME} &{VAR_WAREHOUSE_NAME} &{VAR_SV_YAML}
-- The view name comes from the `name:` field in the YAML. An existing view with
-- the same name is replaced with grants copied.
-- =============================================================================

-- Validate first so a bad definition fails without touching the existing view
CALL SYSTEM$CREATE_SEMANTIC_VIEW_FROM_YAML('&{VAR_DATABASE_NAME}.&{VAR_SCHEMA_NAME}', $$
&{VAR_SV_YAML}
$$, TRUE);

CALL SYSTEM$CREATE_SEMANTIC_VIEW_FROM_YAML('&{VAR_DATABASE_NAME}.&{VAR_SCHEMA_NAME}', $$
&{VAR_SV_YAML}
$$);
