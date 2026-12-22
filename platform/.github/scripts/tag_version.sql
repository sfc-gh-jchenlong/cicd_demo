-- =============================================================================
-- Tag the agent version created by a promotion (run by .github/scripts/promote.py).
--
-- Uses native agent versioning: agent.sql COMMITs the live spec as a new
-- immutable VERSION$N. This script then
--   1. sets that version's COMMENT to deploy_id / git sha / eval status
--   2. moves the PRODUCTION alias to it, and PREVIOUS to the version it replaces
--   3. pins DEFAULT_VERSION to it explicitly (not LAST), so a manual commit in
--      Snowsight can't silently change what users get
--   4. marks the DEPLOYMENT_HISTORY row PROMOTED (control schema)
--
-- Variables: control database schema agent deploy_id git_sha eval_status
-- =============================================================================

WITH tag_version AS PROCEDURE (
  ctl STRING, db STRING, sch STRING, agent STRING, deploy_id STRING, git_sha STRING, eval_status STRING)
RETURNS VARIANT
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'
PACKAGES = ('snowflake-snowpark-python')
HANDLER = 'run'
AS $$
def run(session, ctl, db, sch, agent, deploy_id, git_sha, eval_status):
    fq = f"{db}.{sch}"
    agent_fq = f"{fq}.{agent}"
    versions = [r.as_dict() for r in session.sql(f"SHOW VERSIONS IN AGENT {agent_fq}").collect()]
    named = sorted((v for v in versions if v["name"]), key=lambda v: v["created_on"])
    if not named:
        raise Exception(f"{agent_fq} has no committed versions")
    new = named[-1]["name"]

    hist = session.sql(
        f"SELECT previous_version FROM {ctl}.DEPLOYMENT_HISTORY "
        "WHERE target_database = ? AND target_schema = ? AND agent_name = ? AND deploy_id = ?",
        params=[db, sch, agent, deploy_id]).collect()
    previous = hist[0][0] if hist else None
    if str(previous or "").strip() in ("", "None"):   # first deploy (older rows stored the string 'None')
        previous = None

    comment = f"deploy_id={deploy_id} sha={git_sha} eval={eval_status}".replace("'", "''")
    session.sql(f"ALTER AGENT {agent_fq} MODIFY VERSION {new} SET COMMENT = '{comment}'").collect()
    # Aliases are unique per agent: setting one on a version moves it off the other
    session.sql(f"ALTER AGENT {agent_fq} MODIFY VERSION {new} SET ALIAS = PRODUCTION").collect()
    if previous and previous != new:
        session.sql(f"ALTER AGENT {agent_fq} MODIFY VERSION {previous} SET ALIAS = PREVIOUS").collect()
    session.sql(f"ALTER AGENT {agent_fq} SET DEFAULT_VERSION = '{new}'").collect()

    session.sql(
        f"UPDATE {ctl}.DEPLOYMENT_HISTORY SET status = 'PROMOTED', new_version = ?, "
        "updated_at = CURRENT_TIMESTAMP() "
        "WHERE target_database = ? AND target_schema = ? AND agent_name = ? AND deploy_id = ?",
        params=[new, db, sch, agent, deploy_id]).collect()

    return {"agent": agent_fq, "new_version": new, "previous_version": previous,
            "aliases": {"PRODUCTION": new, "PREVIOUS": previous}}
$$
CALL tag_version('<% control %>', '<% database %>', '<% schema %>', '<% agent %>',
                 '<% deploy_id %>', '<% git_sha %>', '<% eval_status %>');
