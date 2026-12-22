-- =============================================================================
-- Restore the TARGET schema to the snapshot backup_target.sql took just before a
-- promotion. Run by promote.restore_target(): automatically by promote.py when
-- deploying / post-validating / tagging the target fails, or manually via
-- .github/scripts/rollback_wrapper.py. (The staging schema is never restored: it is
-- reset on every run.)
--
-- deploy_id  : the promotion to undo. '' = most recent PROMOTED/FAILED deploy.
-- mode       : full       - restore semantic views, skills AND agent version
--                           from the backup's restore.sql; semantic views the
--                           deploy added (not in the snapshot) are dropped
--              agent_only - only point DEFAULT + PRODUCTION alias back at the
--                           previous agent version (fast; use when only the agent
--                           spec changed)
-- reason     : free text, stored in DEPLOYMENT_HISTORY.message
--
-- The agent itself is never dropped: versions are immutable, so restoring it is a
-- pointer switch and observability history is preserved. If the deploy being
-- undone was the agent's first, there is no previous version and the agent is
-- left as-is (reported in the result).
--
-- Custom tools (UDFs / procedures) are never touched: they are deployed and
-- tested outside this pipeline and don't change during an agent deploy.
--
-- To go back to an arbitrary Git commit (or to restore Cortex Search
-- services), revert the commit in Git and re-run the pipeline.
--
-- DEPLOYMENT_HISTORY / DEPLOY_BACKUPS are read from the control schema
-- ({ENV}_T0_CONTROL.<control_schema>), rows filtered to this target + agent.
--
-- Variables: control database schema agent deploy_id mode reason
-- =============================================================================

WITH restore_target AS PROCEDURE (
  ctl STRING, db STRING, sch STRING, agent STRING, deploy_id STRING, mode STRING, reason STRING)
RETURNS VARIANT
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'
PACKAGES = ('snowflake-snowpark-python')
HANDLER = 'run'
AS $$
import json


def rows(session, sql, params=None):
    return [r.as_dict() for r in session.sql(sql, params=params).collect()]


def run(session, ctl, db, sch, agent, deploy_id, mode, reason):
    fq = f"{db}.{sch}"
    mode = (mode or "full").lower()
    if mode not in ("full", "agent_only"):
        raise Exception(f"mode must be 'full' or 'agent_only', got '{mode}'")

    target = ("target_database = ? AND target_schema = ? AND agent_name = ?", [db, sch, agent])
    if deploy_id:
        hist = rows(session, f"SELECT * FROM {ctl}.DEPLOYMENT_HISTORY WHERE {target[0]} AND deploy_id = ?",
                    target[1] + [deploy_id])
    else:
        hist = rows(session,
                    f"SELECT * FROM {ctl}.DEPLOYMENT_HISTORY WHERE {target[0]} "
                    "AND status IN ('PROMOTED', 'FAILED') ORDER BY created_at DESC LIMIT 1", target[1])
    if not hist:
        raise Exception(f"no deployment to restore (deploy_id='{deploy_id}') for {fq}.{agent} "
                        f"in {ctl}.DEPLOYMENT_HISTORY")
    h = {k.lower(): v for k, v in hist[0].items()}
    if h["status"] == "ROLLED_BACK":
        raise Exception(f"deploy {h['deploy_id']} is already ROLLED_BACK")
    snapshot = json.loads(h["snapshot"]) if h["snapshot"] else {}
    previous = h["previous_version"]
    if str(previous or "").strip() in ("", "None"):   # first deploy (older rows stored the string 'None')
        previous = None
    done = []

    if mode == "full":
        # Drop objects this deploy added, so the schema matches the snapshot exactly
        keep_sv = set(snapshot.get("semantic_views", []))
        for r in rows(session, f"SHOW SEMANTIC VIEWS IN SCHEMA {fq}"):
            if r["name"] not in keep_sv:
                session.sql(f"DROP SEMANTIC VIEW IF EXISTS {fq}.{r['name']}").collect()
                done.append(f"dropped semantic view {r['name']}")

        # Re-create everything that existed before (incl. agent DEFAULT/alias switch)
        session.sql(f"EXECUTE IMMEDIATE FROM '{h['backup_path']}'").collect()
        done.append(f"replayed {h['backup_path']}")

        # Skills stage was created by this deploy: clear what it uploaded
        stage = snapshot.get("skills_stage")
        if stage and not snapshot.get("skills_stage_existed") \
                and rows(session, f"SHOW STAGES LIKE '{stage}' IN SCHEMA {fq}"):
            session.sql(f"REMOVE @{fq}.{stage}").collect()
            done.append(f"cleared @{stage} (did not exist before this deploy)")
    elif previous:
        agent_fq = f"{fq}.{agent}"
        session.sql(f"ALTER AGENT {agent_fq} MODIFY VERSION {previous} SET ALIAS = PRODUCTION").collect()
        session.sql(f"ALTER AGENT {agent_fq} SET DEFAULT_VERSION = '{previous}'").collect()
        done.append(f"agent DEFAULT -> {previous}")

    if not previous:
        done.append("agent had no previous version (first deploy); agent left unchanged")

    session.sql(
        f"UPDATE {ctl}.DEPLOYMENT_HISTORY SET status = 'ROLLED_BACK', "
        f"message = ?, updated_at = CURRENT_TIMESTAMP() WHERE {target[0]} AND deploy_id = ?",
        params=[f"[{mode}] {reason}"] + target[1] + [h["deploy_id"]]).collect()

    return {"rolled_back": h["deploy_id"], "mode": mode, "agent_version": previous, "actions": done}
$$
CALL restore_target('<% control %>', '<% database %>', '<% schema %>', '<% agent %>',
                     '<% deploy_id %>', '<% mode %>', '<% reason %>');
