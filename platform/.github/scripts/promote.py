#!/usr/bin/env python3
"""Promotion gate: act on the evaluation result of the staged (STG) build.

    python3 .github/scripts/promote.py <PASS|FAIL|SKIPPED> [--env <env>] [--deploy-id <id>]

  FAIL     Discard. Target schema is not touched; STG is left in place for
           debugging and reset by the next run. Exits 1 so the pipeline fails.
  PASS     Promote the same commit to the target schema:
  SKIPPED    0. control DDL        tenant T0_CONTROL/*.sql (history + backup stage)
             1. backup_target.sql  snapshot the live target -> @<control>.DEPLOY_BACKUPS/
             2. deploy_all.py      redeploy this commit with schema=<target>, then
                                   run the tenant post-validation SQL (deployment/)
             3. tag_version.sql    comment + PRODUCTION alias + DEFAULT on the new
                                   agent version (native agent versioning)
           If 2-3 fail, rollback.sql puts the target back to the
           step-1 snapshot (restore_target() below).

restore_target() and the snow helpers are also used by rollback_wrapper.py (manual restore).

SKIPPED is never accepted in dev/test. Whether uat/prod may skip (allow_skip
in the env's eval_config.yaml) is enforced by eval_gate.py record-skip, which
must succeed before the workflow promotes a skipped build.

Env used for audit fields: GITHUB_SHA, GITHUB_ACTOR.
"""
import argparse
import datetime
import getpass
import os
import re
import subprocess
import sys
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPTS))
from deploy_all import DeployError, Deployer  # noqa: E402  (sets cwd to the tenant checkout)
from snowflake_config import ConfigError, load  # noqa: E402

NO_SKIP_ENVS = ("dev", "test")
DEPLOY_ID_RE = re.compile(r"^[A-Za-z0-9._-]+$")


class PromoteError(Exception):
    pass


def snow(*args, quiet=False):
    """Run the snow CLI; raise on a non-zero exit."""
    res = subprocess.run(["snow", *args], text=True, stdout=subprocess.PIPE if quiet else None)
    if res.returncode != 0:
        raise PromoteError(f"snow {' '.join(args[:3])} ... failed (exit {res.returncode})")
    return res.stdout


def snow_sql_file(path, warehouse, variables):
    args = ["sql", "-f", str(path), "--warehouse", warehouse]
    for k, v in variables.items():
        args += ["-D", f"{k}={v}"]
    snow(*args)


def restore_target(cfg, deploy_id="", mode="full", reason=None):
    """Put the target schema back to the snapshot taken before promotion `deploy_id`
    ('' = latest PROMOTED/FAILED). mode: full | agent_only (see rollback.sql)."""
    if deploy_id and not DEPLOY_ID_RE.match(deploy_id):
        raise PromoteError(f"invalid deploy id '{deploy_id}'")
    reason = (reason or f"manual restore by {os.environ.get('GITHUB_ACTOR') or getpass.getuser()}").replace("'", "")
    print(f"Restoring {cfg['database']}.{cfg['schema']} (mode: {mode}, deploy: {deploy_id or 'latest'})", flush=True)
    snow_sql_file(SCRIPTS / "rollback.sql", cfg["warehouse"], {
        "control": cfg["control"], "database": cfg["database"], "schema": cfg["schema"],
        "agent": cfg["agent_object"], "deploy_id": deploy_id, "mode": mode, "reason": reason})


def log(msg):
    print(f"\n══ {msg} ══", flush=True)


def step_summary(line):
    path = os.environ.get("GITHUB_STEP_SUMMARY")
    if path:
        with open(path, "a") as fh:
            fh.write(line + "\n")


def git_sha():
    return os.environ.get("GITHUB_SHA") or subprocess.run(
        ["git", "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip() or "unknown"


def promote(cfg, status, deploy_id=None):
    """Returns the process exit code."""
    db, target, env = cfg["database"], cfg["schema"], cfg["env"]
    sha = git_sha()
    actor = os.environ.get("GITHUB_ACTOR") or getpass.getuser()
    deploy_id = deploy_id or f"{env}-{datetime.datetime.now(datetime.timezone.utc):%Y%m%dT%H%M%SZ}-{sha[:7]}"
    if not DEPLOY_ID_RE.match(deploy_id):
        raise PromoteError("deploy id may only contain letters, digits, . _ -")

    if status == "FAIL":
        log(f"Eval FAILED — discarding {db}.{cfg['staging_schema']} build")
        print(f"Target {db}.{target} was not modified.")
        print("STG is kept for debugging and will be reset on the next run.")
        step_summary(f"❌ Eval failed for `{sha}` — not promoted to `{target}`")
        return 1
    if status == "SKIPPED" and env in NO_SKIP_ENVS:
        raise PromoteError(f"eval cannot be skipped in env '{env}'")
    if status not in ("PASS", "SKIPPED"):
        raise PromoteError(f"eval status must be PASS, FAIL or SKIPPED (got '{status}')")

    log(f"Eval {status} — promoting {sha} to {db}.{target} (deploy {deploy_id})")
    common = {"control": cfg["control"], "database": db, "schema": target, "agent": cfg["agent_object"]}
    deployer = Deployer(cfg, target)

    # ── 1. Backup the live target (history + backups in the control schema) ──
    log(f"1/3 Backup {db}.{target}")
    deployer.deploy_control()
    deployer.deploy_schema()
    snow_sql_file(SCRIPTS / "backup_target.sql", cfg["warehouse"], {
        **common, "skills_stage": cfg["skills_stage"], "deploy_id": deploy_id, "env": env,
        "git_sha": sha, "actor": actor, "eval_status": status})

    # From here on, any failure restores the snapshot
    try:
        # ── 2. Deploy the same commit to the target (+ post-validation) ──────
        log(f"2/3 Deploy to {db}.{target}")
        deployer.run(reset=False)

        # ── 3. Tag the new agent version ─────────────────────────────────────
        log("3/3 Tag agent version")
        snow_sql_file(SCRIPTS / "tag_version.sql", cfg["warehouse"], {
            **common, "deploy_id": deploy_id, "git_sha": sha, "eval_status": status})
    except (DeployError, PromoteError) as e:
        print(f"::error::{e}", file=sys.stderr)
        log(f"Promotion FAILED — restoring {db}.{target} to its pre-{deploy_id} snapshot")
        try:
            snow("sql", "-q", f"UPDATE {cfg['deployment_history']} SET status = 'FAILED', "
                 "message = 'promotion step failed', updated_at = CURRENT_TIMESTAMP() "
                 f"WHERE target_database = '{db}' AND target_schema = '{target}' "
                 f"AND agent_name = '{cfg['agent_object']}' AND deploy_id = '{deploy_id}';", quiet=True)
        except PromoteError:
            pass   # the restore below still runs
        try:
            restore_target(cfg, deploy_id, "full", f"auto: promotion of {sha} failed")
            print("Target restored to its pre-promotion snapshot.")
        except PromoteError as rb:
            print(f"::error::AUTOMATIC RESTORE FAILED for {deploy_id} ({rb}) — manual action needed:", file=sys.stderr)
            print(f"::error::  .github/scripts/rollback_wrapper.py --env {env} --deploy-id {deploy_id}"
                  "   or revert the commit in Git and re-run the pipeline", file=sys.stderr)
        step_summary(f"⚠️ Promotion of `{sha}` failed; target restored to its snapshot (deploy `{deploy_id}`)")
        return 1

    log(f"Promoted {sha} -> {db}.{target} (deploy {deploy_id})")
    step_summary(f"✅ Promoted `{sha}` to `{target}` (eval {status}, deploy `{deploy_id}`)")
    return 0


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("status", type=str.upper, help="PASS | FAIL | SKIPPED")
    ap.add_argument("--env", default=os.environ.get("DEPLOY_ENV") or "dev")
    ap.add_argument("--deploy-id", default=None)
    ap.add_argument("--config", default=None, help="tenant snowflake_config.yaml (default: .github/config/)")
    ap.add_argument("--check-schema", default=None, metavar="SCHEMA",
                    help="fail unless SCHEMA is 'target' or the env's target schema (used by the deploy action)")
    args = ap.parse_args()

    try:
        cfg = load(args.env, args.config)
        os.environ["SNOWFLAKE_CONFIG"] = cfg["config_file"]
        if args.check_schema and args.check_schema not in ("target", cfg["schema"]):
            raise PromoteError(f"promotion is to the target schema ({cfg['schema']}), got {args.check_schema}")
        return promote(cfg, args.status, args.deploy_id)
    except (ConfigError, PromoteError) as e:
        print(f"::error::{e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
