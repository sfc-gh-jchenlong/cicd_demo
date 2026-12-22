#!/usr/bin/env python3
"""Manual rollback of the TARGET schema (operator tool; the pipeline does not call it).

    python3 .github/scripts/rollback_wrapper.py [--env <env>] [--deploy-id <id>] [--agent-only] [--reason <text>]
    python3 .github/scripts/rollback_wrapper.py [--env <env>] --list

  (default)     Undo the most recent promotion: replay the snapshot taken
                just before it (semantic views, skills) and point the
                agent's DEFAULT + PRODUCTION alias back at the previous version.
  --deploy-id   Undo a specific promotion (see --list).
  --agent-only  Only switch the agent version back; leave other objects.
  --list        Show recent deployments of this target from DEPLOYMENT_HISTORY.

The rollback itself is promote.restore_target() -> rollback.sql, the same
code promote.py runs automatically when a promotion fails.
Connection: snow CLI default connection. Tenant checkout: $TENANT_ROOT or cwd.
"""
import argparse
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from snowflake_config import ConfigError, load  # noqa: E402
from promote import PromoteError, restore_target, snow  # noqa: E402  (sets cwd to the tenant checkout)


def list_deployments(cfg):
    snow("sql", "-q", f"""SELECT deploy_id, status, eval_status, previous_version, new_version,
        LEFT(git_sha, 7) AS sha, actor, created_at, message
      FROM {cfg['deployment_history']}
     WHERE target_database = '{cfg['database']}' AND target_schema = '{cfg['schema']}'
       AND agent_name = '{cfg['agent_object']}'
     ORDER BY created_at DESC LIMIT 20;""")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--env", default=os.environ.get("DEPLOY_ENV") or "dev")
    ap.add_argument("--deploy-id", default="")
    ap.add_argument("--agent-only", action="store_true")
    ap.add_argument("--reason")
    ap.add_argument("--list", action="store_true")
    ap.add_argument("--config", default=None, help="tenant snowflake_config.yaml (default: .github/config/)")
    args = ap.parse_args()

    try:
        cfg = load(args.env, args.config)
        if args.list:
            list_deployments(cfg)
        else:
            restore_target(cfg, args.deploy_id, "agent_only" if args.agent_only else "full", args.reason)
    except (ConfigError, PromoteError) as e:
        print(f"::error::{e}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
