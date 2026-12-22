#!/usr/bin/env python3
"""Deploy the agent stack (semantic views, search, skills, agent) into one schema.

    python3 .github/scripts/deploy_all.py <schema> [--env dev|test|uat|prod] [--reset] [--config <f>]

    STG     : deploy_all.py FINANCE_AGENT_STG --env dev --reset
    Promote : deploy_all.py FINANCE_AGENT     --env dev          (via promote.py)
Same commit both times; only the schema changes.

Order (the agent DDL binds to everything before it); folders are fixed
(snowflake_config.paths(), under datamodel/snowflake/<datamodel_project>/T5_PRESENTATION/)
and skipped when empty:
  0. control        T0_CONTROL/*.sql (control schema: deployment history,
                    backups, eval tables + stages; all IF NOT EXISTS)
  1. semantic views semantic_views/*.yml rendered through deploy.sql, plus any
                    other *.sql (CREATE SEMANTIC VIEW) in the folder
  2. search         searches/*.sql
  3. skills         stages/agent_skills.sql, then skills/** -> @AGENT_SKILLS/** with
                    --recursive --overwrite; files deleted from the repo are
                    removed from the stage; every file is verified with LIST
  4. agent          the one agents/*.sql
  5. post-validate  deployment/post_validation.sql, if present; any error exits
                    non-zero (promote.py then restores the target)
Custom tools (UDFs / procedures) are not deployed here: they are deployed and
tested beforehand, and the agent only references them.

--reset  CREATE OR REPLACE the schema first; only allowed on staging_schema.

SQL files get the &{VAR_*} values of snowflake_config.sql_vars() as -D, plus
VAR_DEPLOY_TIMESTAMP (and VAR_SV_YAML inside the semantic view template).
Connection: snow CLI default connection. Tenant checkout: $TENANT_ROOT or cwd.
Exit code 1 on any failure.
"""
import argparse
import datetime
import json
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from snowflake_config import ConfigError, load, sql_vars  # noqa: E402
from render_semantic_views import render  # noqa: E402

# Tenant repo checkout (these scripts live in the central pipeline repo)
ROOT = Path(os.environ.get("TENANT_ROOT") or os.getcwd()).resolve()
os.chdir(ROOT)   # config and artifact paths are relative to the tenant repo


class DeployError(Exception):
    pass


def log(msg):
    print(f"\n── {msg} ──", flush=True)


def skip(msg):
    print(f"  skip: {msg}", flush=True)


def has_statements(path):
    """Any line that is not blank or a -- comment."""
    return any(l.strip() and not l.lstrip().startswith("--") for l in Path(path).read_text().splitlines())


def is_hidden(rel):
    """.gitkeep / .DS_Store and other dot files are not skill content."""
    return rel.rsplit("/", 1)[-1].startswith(".")


class Deployer:
    def __init__(self, cfg, schema):
        self.cfg, self.schema = cfg, schema
        self.db, self.wh = cfg["database"], cfg["warehouse"]
        self.vars = sql_vars(cfg, schema, deploy_timestamp=f"{datetime.datetime.now(datetime.timezone.utc):%Y-%m-%dT%H:%M:%SZ}")

    # ── snow CLI ─────────────────────────────────────────────────────────────
    def snow(self, *args, quiet=False, capture=False):
        res = subprocess.run(["snow", *args], text=True,
                             stdout=subprocess.PIPE if (quiet or capture) else None)
        if res.returncode != 0:
            raise DeployError(f"snow {' '.join(args[:3])} ... failed (exit {res.returncode})")
        return res.stdout

    def query(self, sql, quiet=True):
        return self.snow("sql", "-q", sql, quiet=quiet)

    def query_json(self, sql):
        return json.loads(self.snow("sql", "-q", sql, "--format", "json", capture=True) or "[]")

    def run_sql_file(self, path, extra=None):
        print(f"  snow sql -f {path}", flush=True)
        args = ["sql", "-f", str(path), "--warehouse", self.wh]
        for k, v in {**self.vars, **(extra or {})}.items():
            args += ["-D", f"{k}={v}"]
        self.snow(*args)

    # ── Control schema (T0_CONTROL/*.sql) ────────────────────────────────────
    def deploy_control(self):
        """Config + log objects in the control schema (environments.<env>.database/schema); idempotent."""
        log(f"control objects ({self.cfg['control']})")
        if not self.cfg["control_ddl"]:
            raise DeployError(f"no control DDL ({self.cfg['control_dir']}/*.sql) found")
        for ddl in self.cfg["control_ddl"]:
            if has_statements(ddl):
                self.run_sql_file(ddl)

    # ── Agent schema (staging is reset on every run; the target is never dropped) ─
    def deploy_schema(self, reset=False):
        if reset:
            log(f"Reset {self.db}.{self.schema}")
            self.query(f"CREATE OR REPLACE SCHEMA {self.db}.{self.schema};", quiet=False)
        else:
            self.query(f"CREATE SCHEMA IF NOT EXISTS {self.db}.{self.schema};")

    # ── Artifact steps (fixed folders, see snowflake_config.paths()) ──────────
    def deploy_semantic_views(self):
        cfg = self.cfg
        template, folder = Path(cfg["semantic_view_template"]), Path(cfg["semantic_views"])
        # YAML views: rendered here (whole YAML documents are too large for -D)
        yamls = sorted([*folder.glob("*.yml"), *folder.glob("*.yaml")])
        if yamls:
            if not template.is_file():
                raise DeployError(f"{template} not found (needed to deploy the *.yml semantic views)")
            body = "\n".join(l for l in template.read_text().splitlines() if not l.lstrip().startswith("--"))
            chunks = []
            for f in yamls:
                sv_yaml = render(f.read_text(), self.vars, str(f))
                if "$$" in sv_yaml:
                    raise DeployError(f"{f} contains '$$', which breaks the dollar-quoted CALL")
                chunks.append(f"-- source: {f}\n" + render(body, {**self.vars, "VAR_SV_YAML": sv_yaml}, str(template)))
                print(f"  rendered {f}", flush=True)
            with tempfile.NamedTemporaryFile("w", suffix=".sql", prefix="sv_deploy_", delete=False) as fh:
                fh.write("\n".join(chunks))
            try:
                self.snow("sql", "-f", fh.name, "--warehouse", self.wh)
            finally:
                os.unlink(fh.name)
        # DDL views: any other *.sql next to the template
        ddl = [f for f in sorted(folder.glob("*.sql")) if f.resolve() != template.resolve()]
        for f in ddl:
            self.run_sql_file(f)
        if not yamls and not ddl:
            skip(f"no semantic views in {folder}")

    def deploy_searches(self):
        files = sorted(Path(self.cfg["searches"]).glob("*.sql"))
        if not files:
            skip(f"no *.sql in {self.cfg['searches']}")
        for f in files:
            if has_statements(f):
                self.run_sql_file(f)

    def deploy_skills(self):
        src = Path(self.cfg["skills"])
        stage = f"{self.db}.{self.schema}.{self.cfg['skills_stage']}"
        if not src.is_dir() or not any(p.is_dir() for p in src.iterdir()):
            skip(f"no skill folders in {src}")
            return
        self.run_sql_file(self.cfg["skills_stage_ddl"])

        # Repo file list relative to source_dir, e.g. yoy_calculation/scripts/calc_yoy.sql
        local = sorted(p.relative_to(src).as_posix() for p in src.rglob("*")
                       if p.is_file() and not is_hidden(p.relative_to(src).as_posix()))

        def staged():
            # LIST name is "<stage>/<path>"
            return {r["name"].split("/", 1)[-1] for r in self.query_json(f"LIST @{stage};")}

        # Remove stage files that are no longer in the repo (deleted skills / files)
        for rel in sorted(staged() - set(local)):
            if not is_hidden(rel):
                print(f"  remove: {rel}", flush=True)
                self.query(f"REMOVE '@{stage}/{rel}';")

        # --overwrite is required, or unchanged file names are silently skipped
        print(f"  snow stage copy {src}/ @{stage}/ --recursive --overwrite", flush=True)
        self.snow("stage", "copy", f"{src}/", f"@{stage}/", "--recursive", "--overwrite",
                  "--no-auto-compress", quiet=True)
        self.query(f"ALTER STAGE {stage} REFRESH;")

        # Verify every repo file is on the stage (a partial upload can land SKILL.md without its scripts)
        on_stage = staged()
        missing = [p for p in local if p not in on_stage]
        print(f"  verified {len(local) - len(missing)}/{len(local)} skill file(s) on stage", flush=True)
        if missing:
            raise DeployError("missing on stage: " + ", ".join(missing))

    def deploy_agent(self):
        self.run_sql_file(self.cfg["agent_ddl"])

    # ── Run ──────────────────────────────────────────────────────────────────
    def run(self, reset):
        cfg = self.cfg
        if self.schema not in (cfg["schema"], cfg["staging_schema"]):
            raise DeployError(f"'{self.schema}' is neither schema ({cfg['schema']}) nor "
                              f"staging_schema ({cfg['staging_schema']}) for env '{cfg['env']}'")
        if reset and self.schema != cfg["staging_schema"]:
            raise DeployError(f"--reset is only allowed on the staging schema ({cfg['staging_schema']})")

        sha = subprocess.run(["git", "rev-parse", "--short", "HEAD"], capture_output=True, text=True).stdout.strip()
        print(f"Agent:  {cfg['agent']}  (env: {cfg['env']}, commit: {sha or 'n/a'})")
        print(f"Target: {self.db}.{self.schema}")

        # Control schema objects first: the eval gate and promotion write to them
        self.deploy_control()

        self.deploy_schema(reset)

        # Dependency order: the agent binds to semantic views, search services and skills by name
        for step, where in ((self.deploy_semantic_views, cfg["semantic_views"]),
                            (self.deploy_searches, cfg["searches"]),
                            (self.deploy_skills, cfg["skills"]),
                            (self.deploy_agent, cfg["agent_ddl"])):
            log(f"{step.__name__.removeprefix('deploy_').replace('_', ' ')} ({where})")
            step()

        post = cfg["post_validation"]
        log(f"post-validate ({post})")
        if Path(post).is_file() and has_statements(post):
            self.run_sql_file(post)
        else:
            skip(f"{post} not found or empty")

        log(f"Done: {cfg['agent']} -> {self.db}.{self.schema}")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("schema", help="the env's schema or staging_schema, or the keyword 'staging' / 'target'")
    ap.add_argument("--env", default=os.environ.get("DEPLOY_ENV") or "dev")
    ap.add_argument("--reset", action="store_true", help="CREATE OR REPLACE the schema first (staging only)")
    ap.add_argument("--config", default=None, help="tenant snowflake_config.yaml (default: .github/config/)")
    args = ap.parse_args()

    if not re.match(r"^[A-Za-z_][A-Za-z0-9_$]*$", args.schema):
        print(f"::error::Invalid schema identifier '{args.schema}'", file=sys.stderr)
        return 1
    try:
        cfg = load(args.env, args.config)
        os.environ["SNOWFLAKE_CONFIG"] = cfg["config_file"]
        # Keywords, as used by the workflows: staging -> staging_schema, target -> schema
        schema = {"staging": cfg["staging_schema"], "target": cfg["schema"]}.get(args.schema, args.schema)
        Deployer(cfg, schema).run(args.reset)
    except (ConfigError, DeployError) as e:
        print(f"::error::{e}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
