"""
Load the tenant's .github/config/snowflake_config.yaml for one env.

Usage:
    from snowflake_config import load, sql_vars                # pipeline scripts
    python3 .github/scripts/snowflake_config.py --env dev      # print the resolved config

Config location (first that exists): --config, $SNOWFLAKE_CONFIG,
.github/config/snowflake_config.yaml.

Config format (only tenant inputs; keys starting with '_' are comments):
    common:
      datamodel_project: 'el02508'          # folder under datamodel/snowflake/
      pre_validation_script: 'deployment/pre_validation.sql'    # optional tenant checks,
      post_validation_script: 'deployment/post_validation.sql'  #   relative to the repo root
      var: {VAR_PRODUCT_NAME: 'FINANCE', VAR_AGENT_NAME: 'FINANCE_AGENT', ...}   # global
    environments:
      dev:
        database: 'DEV_T0_CONTROL'          # control location: deployment history,
        schema: 'JOB_CONTROL_FINANCE'       #   backups, eval tables + stages
        var: {VAR_ENVIRONMENT_NAME: 'DEV', VAR_DATABASE_NAME: ..., ...}          # wins over common
Variable names are upper case VAR_*; values are strings. They are passed to tenant
SQL / YAML as-is. The pipeline itself reads these reserved ones (REQUIRED_VARS):
    VAR_DATABASE_NAME, VAR_SCHEMA_NAME (target), VAR_STAGING_SCHEMA_NAME,
    VAR_WAREHOUSE_NAME, VAR_AGENT_NAME
and sets these per run (PIPELINE_VARS; not allowed in the config):
    VAR_SCHEMA_NAME is replaced by the schema being deployed (staging, then target),
    VAR_SKILLS_STAGE_NAME, VAR_DEPLOY_TIMESTAMP, VAR_SV_YAML (semantic view template)

Everything else is fixed by the tenant repo layout (paths() under
datamodel/snowflake/<datamodel_project>/) and deployed in this order, because
the agent binds to the others by name:
    semantic_views/ -> searches/ -> skills/ -> agents/
Custom tools (UDFs / procedures) are deployed and tested outside this pipeline;
the agent only references them.

Tenant SQL / YAML reference values as &{VAR_NAME} (SnowSQL syntax, resolved by
`snow sql -D`); sql_vars() is the one list of values every script substitutes.

All config and log objects (deployment history, backups, eval questions/results,
eval config) live in the control schema environments.<env>.database / .schema,
created by the tenant's T0_CONTROL/*.sql (deployed on every run, IF NOT EXISTS).
The pipeline only reads / writes them, under the fixed names in CONTROL_OBJECTS.
"""

import argparse
import os
import re
import sys

import yaml

ENVS = ("dev", "test", "uat", "prod")
IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]*$")
FOLDER = re.compile(r"^[A-Za-z0-9_-]+$")      # one path segment, no '/' or '..'
VAR_NAME = re.compile(r"^VAR_[A-Z0-9_]+$")
# Read by the pipeline itself (must be plain identifiers)
REQUIRED_VARS = ("VAR_DATABASE_NAME", "VAR_SCHEMA_NAME", "VAR_STAGING_SCHEMA_NAME",
                 "VAR_WAREHOUSE_NAME", "VAR_AGENT_NAME")
# Set by the pipeline per run
PIPELINE_VARS = ("VAR_SKILLS_STAGE_NAME", "VAR_DEPLOY_TIMESTAMP", "VAR_SV_YAML")
CONFIG_CANDIDATES = (".github/config/snowflake_config.yaml",)


def paths(project):
    """Fixed tenant repo layout (see tenant_template_repo), relative to the repo root.
    `project` is the folder under datamodel/snowflake/ (config key common.datamodel_project)."""
    base = f"datamodel/snowflake/{project}"
    t5 = f"{base}/T5_PRESENTATION"
    return {
        "datamodel_dir": base,
        "semantic_views": f"{t5}/semantic_views",            # *.yml through deploy.sql, plus CREATE SEMANTIC VIEW *.sql
        "semantic_view_template": f"{t5}/semantic_views/deploy.sql",
        "searches": f"{t5}/searches",                        # every *.sql
        "skills": f"{t5}/skills",                            # one folder per skill, each with SKILL.md
        "skills_stage_ddl": f"{t5}/stages/agent_skills.sql",
        "agents": f"{t5}/agents",                            # exactly one *.sql: the agent DDL
        "control_dir": f"{base}/T0_CONTROL",                 # every *.sql: control schema DDL
    }


SKILLS_STAGE = "AGENT_SKILLS"                            # {database}.{schema}.AGENT_SKILLS
SKILL_FILE = "SKILL.md"
EVAL_CONFIG_FILE = "eval_config.yaml"                    # on the EVAL_CONFIG stage
# Objects in the control schema (created by the tenant's T0_CONTROL/*.sql)
CONTROL_OBJECTS = {
    "deployment_history": "DEPLOYMENT_HISTORY",   # one row per promotion (all agents)
    "backup_stage": "DEPLOY_BACKUPS",              # pre-promotion snapshots
    "eval_questions": "EVAL_QUESTIONS",           # questions the eval datasets are built from
    "eval_results": "EVAL_RESULTS",               # one row per gate run
    "eval_config_stage": "EVAL_CONFIG",           # holds eval_config.yaml (not in Git)
    "eval_run_stage": "EVAL_RUN_CONFIG",          # per-run evaluation YAML written by the gate
}


class ConfigError(Exception):
    pass


def find_config(explicit=None):
    for path in (explicit, os.environ.get("SNOWFLAKE_CONFIG"), *CONFIG_CANDIDATES):
        if path and os.path.isfile(path):
            return path
    raise ConfigError(f"config not found (tried {explicit or ''} $SNOWFLAKE_CONFIG "
                      f"{' '.join(CONFIG_CANDIDATES)})")


def _sql_files(folder):
    return sorted(os.path.join(folder, f) for f in os.listdir(folder) if f.endswith(".sql")) \
        if os.path.isdir(folder) else []


def load(env_name, config=None):
    """Parse + validate the config for one env. Returns a dict (see module doc)."""
    path = find_config(config)
    with open(path) as fh:
        m = yaml.safe_load(fh) or {}

    if env_name not in ENVS:
        raise ConfigError(f"env must be one of {ENVS}, got '{env_name}'")
    env = (m.get("environments") or {}).get(env_name)
    if not env:
        raise ConfigError(f"environment '{env_name}' not defined in {path}")

    common = m.get("common") or {}
    where = f"environments.{env_name} in {path}"

    # Variables: common.var, overridden by environments.<env>.var
    variables = {}
    for section, block in (("common", common), (f"environments.{env_name}", env)):
        for k, v in (block.get("var") or {}).items():
            if not VAR_NAME.match(str(k)):
                raise ConfigError(f"{section}.var.{k}: variable names must be upper case VAR_* ({path})")
            if not isinstance(v, str):
                raise ConfigError(f"{section}.var.{k}: value must be a string, e.g. '{v}' ({path})")
            if k in PIPELINE_VARS:
                raise ConfigError(f"{section}.var.{k} is set by the pipeline; remove it ({path})")
            variables[k] = v
    for k in REQUIRED_VARS:
        if not IDENT.match(variables.get(k, "")):
            raise ConfigError(f"{k}='{variables.get(k, '')}' is missing or not a plain identifier "
                              f"(common.var or {where}.var)")

    out = {
        "config_file": path,
        "env": env_name,
        "vars": variables,
        "agent": variables["VAR_AGENT_NAME"],
        "agent_object": variables["VAR_AGENT_NAME"],
        "database": variables["VAR_DATABASE_NAME"],
        "warehouse": variables["VAR_WAREHOUSE_NAME"],
        "schema": variables["VAR_SCHEMA_NAME"],
        "staging_schema": variables["VAR_STAGING_SCHEMA_NAME"],
        # Control location (deployment history, backups, eval tables + stages)
        "control_database": str(env.get("database") or ""),
        "control_schema": str(env.get("schema") or ""),
    }
    for k in ("control_database", "control_schema"):
        if not IDENT.match(out[k]):
            raise ConfigError(f"{k.split('_')[1]}='{out[k]}' is missing or not a plain identifier ({where})")
    if out["schema"].upper() == out["staging_schema"].upper():
        raise ConfigError(f"VAR_STAGING_SCHEMA_NAME must differ from VAR_SCHEMA_NAME ({where}; "
                          "the staging schema is reset on every run)")

    out["control"] = f"{out['control_database']}.{out['control_schema']}"
    out.update({k: f"{out['control']}.{v}" for k, v in CONTROL_OBJECTS.items()})

    # Folder under datamodel/snowflake/ holding T0_CONTROL/ and T5_PRESENTATION/
    project = str(common.get("datamodel_project") or "")
    if not FOLDER.match(project):
        raise ConfigError(f"common.datamodel_project='{project}' is missing or not a single folder name "
                          f"(the folder under datamodel/snowflake/, in {path})")
    out["datamodel_project"] = project
    layout = paths(project)
    if not os.path.isdir(layout["datamodel_dir"]):
        raise ConfigError(f"{layout['datamodel_dir']}/ not found (common.datamodel_project in {path})")
    out.update(layout)
    # Tenant validation SQL (optional files; skipped when absent)
    for key, cfg_key in (("pre_validation", "pre_validation_script"), ("post_validation", "post_validation_script")):
        rel = str(common.get(cfg_key) or "")
        norm = os.path.normpath(rel)
        if not rel or os.path.isabs(rel) or norm.startswith("..") or not rel.endswith(".sql"):
            raise ConfigError(f"common.{cfg_key}='{rel}' must be a .sql path inside the repo, "
                              f"e.g. 'deployment/{key}.sql' ({path})")
        out[key] = norm
    out["control_ddl"] = _sql_files(layout["control_dir"])
    agent_ddl = _sql_files(layout["agents"])
    if len(agent_ddl) != 1:
        raise ConfigError(f"{layout['agents']}/ must hold exactly one agent *.sql, found {len(agent_ddl)}")
    out["agent_ddl"] = agent_ddl[0]
    out["skills_stage"] = SKILLS_STAGE
    out["skill_file"] = SKILL_FILE
    out["eval_config_file"] = EVAL_CONFIG_FILE
    return out


def sql_vars(cfg, schema, **extra):
    """&{VAR_*} values for tenant SQL / YAML deployed into `schema` (STG or target):
    the config's variables, with VAR_SCHEMA_NAME set to `schema`, plus the pipeline's."""
    out = {**cfg["vars"], "VAR_SCHEMA_NAME": schema, "VAR_SKILLS_STAGE_NAME": cfg["skills_stage"]}
    out.update({f"VAR_{k.upper()}": v for k, v in extra.items()})
    return out


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--env", required=True, help="dev | test | uat | prod")
    p.add_argument("--config", default=None)
    args = p.parse_args()

    try:
        cfg = load(args.env, args.config)
    except ConfigError as e:
        print(f"snowflake_config: {e}", file=sys.stderr)
        sys.exit(1)
    print(yaml.safe_dump({**cfg, "sql_vars": sql_vars(cfg, cfg["staging_schema"])}, sort_keys=False))


if __name__ == "__main__":
    main()
