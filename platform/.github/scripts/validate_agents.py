#!/usr/bin/env python3
"""Pre-validation for one env of the tenant agent stack.

Runs before anything is deployed. Files are templated (&{VAR_NAME}, <% x %> also accepted);
they are rendered with the env's config values first, as deploy_all.py will.

  1. Config     parse .github/config/snowflake_config.yaml; exactly one agent DDL
  2. Lint       control DDL (T0_CONTROL/*.sql) only creates objects in the control
                schema; agent DDL is CREATE [OR ALTER|OR REPLACE] AGENT <db>.<schema>.<name>
                and every SPECIFICATION $$...$$ block is valid YAML; semantic
                view YAML parses and has a `name`; every skill folder has
                SKILL.md with a `name` and every relative file it references
                exists; no unknown &{...} variables
  3. Snowflake  connects; database, control database and warehouse exist
  4. Tools      every procedure / function the agent spec references in
                tool_resources (identifier) exists: custom tools are deployed and
                tested before the agent, never by this pipeline
  5. Compile    in the target schema (staging if the target doesn't exist yet;
                skipped on a first deploy where neither exists), one session so
                temporary objects vanish when it closes:
                  semantic views  YAML: SYSTEM$CREATE_SEMANTIC_VIEW_FROM_YAML(..., TRUE)
                                  DDL:  CREATE SEMANTIC VIEW CI_VALIDATE_..., dropped after
                  agent           CREATE TEMPORARY AGENT per spec block
                  warehouses      named in tool_resources.*.execution_environment
  6. Tenant     deployment/pre_validation.sql: each statement is run; any error
                fails validation

Statements are split with sqlparse. Grammar is checked by Snowflake (step 4),
not offline.

Usage:
  python3 .github/scripts/validate_agents.py --env dev
  python3 .github/scripts/validate_agents.py --env prod --connection ci

Exit code 1 if any error was found.
"""
import argparse
import os
import re
import sys
import uuid
from pathlib import Path

import sqlparse
import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))
from snowflake_config import ConfigError, load, sql_vars  # noqa: E402

# Tenant repo checkout (these scripts live in the central pipeline repo)
ROOT = Path(os.environ.get("TENANT_ROOT") or os.getcwd()).resolve()
os.chdir(ROOT)   # config and artifact paths are relative to the tenant repo

IDENT = r'(?:"[^"]+"|[\w$]+)'
PLACEHOLDER = re.compile(r"<%\s*(\w+)\s*%>|&\{\s*(\w+)\s*\}")
SPEC_RE = re.compile(r"SPECIFICATION\s*=?\s*\$\$(.*?)\$\$", re.S | re.I)
SQL_COMMENT_RE = re.compile(r"--[^\n]*|/\*.*?\*/", re.S)
CREATE_AGENT_RE = re.compile(
    rf"\bCREATE\s+(?:OR\s+(?:REPLACE|ALTER)\s+)?(?:SECURE\s+)?AGENT\s+(?:IF\s+NOT\s+EXISTS\s+)?"
    rf"({IDENT}(?:\.{IDENT})*)", re.I)
CREATE_SV_RE = re.compile(
    rf"^\s*CREATE\s+(?:OR\s+REPLACE\s+)?SEMANTIC\s+VIEW\s+(?:IF\s+NOT\s+EXISTS\s+)?({IDENT}(?:\.{IDENT})*)", re.I)
# Any CREATE in the control DDL (schema, table, stage, view, ...): group 1 is the object name
CREATE_ANY_RE = re.compile(
    rf"^\s*CREATE\s+(?:OR\s+(?:REPLACE|ALTER)\s+)?(?:TRANSIENT\s+|TEMP(?:ORARY)?\s+)?"
    rf"(?:SCHEMA|TABLE|STAGE|VIEW|SEQUENCE|FILE\s+FORMAT|STREAM|TASK)\s+(?:IF\s+NOT\s+EXISTS\s+)?"
    rf"({IDENT}(?:\.{IDENT})*)", re.I)
# Relative paths a SKILL.md points at: [text](path) links, or bare scripts/... style paths
SKILL_LINK_RE = re.compile(r"\]\(([^)\s#]+)(?:#[^)]*)?\)")
SKILL_PATH_RE = re.compile(r"(?<![\w/.-])((?:scripts|references|assets)/[\w./-]*\w)")


class Report:
    def __init__(self):
        self.errors = []
        self.warnings = []

    def error(self, where, msg):
        self.errors.append(f"{where}: {msg}")

    def warn(self, where, msg):
        self.warnings.append(f"{where}: {msg}")


def line_of(text, pos):
    return text.count("\n", 0, pos) + 1


def sql_str(s):
    return "'" + s.replace("\\", "\\\\").replace("'", "''") + "'"


def blank_comments(text):
    """Replace comments with spaces, keeping offsets, so regexes don't match inside them."""
    return SQL_COMMENT_RE.sub(lambda c: re.sub(r"[^\n]", " ", c.group(0)), text)


def ci_name(fqn, run_id):
    """DB.SCHEMA.NAME -> DB.SCHEMA.CI_VALIDATE_<run>_NAME (inside the quotes if NAME is quoted)."""
    *prefix, name = re.findall(IDENT, fqn)
    prefix_s = "".join(p + "." for p in prefix)
    if name.startswith('"'):
        return f'{prefix_s}"CI_VALIDATE_{run_id}_{name[1:]}'
    return f"{prefix_s}CI_VALIDATE_{run_id}_{name.upper()}"


def render(text, values, rep=None, where=None):
    """Substitute &{VAR} / <% VAR %> like `snow sql -D`. Unknown names are left
    as-is and reported (they would reach Snowflake unresolved)."""
    def sub(m):
        key = m.group(1) or m.group(2)
        if key not in values and rep is not None:
            rep.error(where, f"undefined variable '{key}' (known: {', '.join(sorted(values))})")
        return values.get(key, m.group(0))
    return PLACEHOLDER.sub(sub, text)


def statements(text):
    """sqlparse split -> [(offset, statement)], skipping comment-only chunks."""
    out, pos = [], 0
    for stmt in sqlparse.split(text):
        offset = max(text.find(stmt, pos), pos)
        pos = offset + len(stmt)
        if blank_comments(stmt).strip().strip(";").strip():
            out.append((offset + len(stmt) - len(stmt.lstrip()), stmt))
    return out


class Stack:
    """What the compile step needs, collected while linting."""

    def __init__(self):
        self.agent_fqn = None
        self.specs = []          # (where, spec_text)
        self.warehouses = {}     # warehouse name -> where it is first used
        self.tool_refs = {}      # (PROCEDURE|FUNCTION, db.schema.name) -> where it is first used
        self.sv_yaml = []        # (where, rendered yaml)
        self.sv_ddl = []         # (where, statement, fqn, span)


# ── 1 + 2. Config and lint ───────────────────────────────────────────────────
def read(rel, rep, optional=False):
    path = ROOT / rel
    if path.is_file():
        return path.read_text()
    if not optional:
        rep.error(rel, "file not found")
    return None


def lint_semantic_views(cfg, values, rep, stack):
    template = Path(cfg["semantic_view_template"]).name
    folder = ROOT / cfg["semantic_views"]
    for f in sorted(folder.iterdir()) if folder.is_dir() else []:
        where = str(f.relative_to(ROOT))
        if f.suffix in (".yml", ".yaml"):
            text = render(f.read_text(), values, rep, where)
            if "$$" in text:
                rep.error(where, "contains '$$', which breaks the dollar-quoted CALL")
                continue
            try:
                doc = yaml.safe_load(text)
            except yaml.YAMLError as e:
                rep.error(where, f"invalid YAML: {e}")
                continue
            if not isinstance(doc, dict) or not doc.get("name"):
                rep.error(where, "missing top-level 'name'")
            else:
                stack.sv_yaml.append((where, text))
        elif f.suffix == ".sql" and f.name != template:
            # CREATE SEMANTIC VIEW DDL files next to the YAML template
            text = render(f.read_text(), values, rep, where)
            for offset, stmt in statements(text):
                m = CREATE_SV_RE.match(blank_comments(stmt))
                if not m or m.group(1).count(".") != 2:
                    rep.error(f"{where}:{line_of(text, offset)}", "expected CREATE SEMANTIC VIEW <db>.<schema>.<name>")
                else:
                    stack.sv_ddl.append((f"{where}:{line_of(text, offset)}", stmt, m.group(1), m.span()))
    if not stack.sv_yaml and not stack.sv_ddl:
        rep.error(cfg["semantic_views"], "no semantic views (*.yml / *.yaml, or CREATE SEMANTIC VIEW *.sql)")


def lint_agent(cfg, values, rep, stack):
    rel = cfg["agent_ddl"]
    text = read(rel, rep)
    if text is None:
        return
    text = render(text, values, rep, rel)
    m = CREATE_AGENT_RE.search(blank_comments(text))
    if not m:
        rep.error(rel, "no CREATE AGENT statement found")
    elif m.group(1).count(".") != 2:
        rep.error(f"{rel}:{line_of(text, m.start(1))}", f"agent name '{m.group(1)}' must be DATABASE.SCHEMA.NAME")
    else:
        stack.agent_fqn = m.group(1)
    blocks = list(SPEC_RE.finditer(text))
    if not blocks:
        rep.error(rel, "no 'FROM SPECIFICATION $$...$$' block found")
    for b in blocks:
        where = f"{rel}:{line_of(text, b.start(1))} (spec)"
        try:
            spec = yaml.safe_load(b.group(1))
        except yaml.YAMLError as e:
            rep.error(where, f"invalid YAML: {e}")
            continue
        stack.specs.append((where, b.group(1)))
        resources = spec.get("tool_resources") if isinstance(spec, dict) else None
        for res in (resources or {}).values():
            if not isinstance(res, dict):
                continue
            wh = (res.get("execution_environment") or {}).get("warehouse")
            if isinstance(wh, str) and wh:
                stack.warehouses.setdefault(wh, where)
            # Custom tool (generic tool on a procedure / function), deployed outside this pipeline
            kind, ident = str(res.get("type", "")).upper(), res.get("identifier")
            if kind in ("PROCEDURE", "FUNCTION") and isinstance(ident, str):
                if ident.count(".") != 2:
                    rep.error(where, f"tool identifier '{ident}' must be DATABASE.SCHEMA.NAME")
                else:
                    stack.tool_refs.setdefault((kind, ident), where)


def lint_skills(cfg, rep):
    src = ROOT / cfg["skills"]
    if not src.is_dir():
        return
    skill_file = cfg["skill_file"]
    for d in sorted(p for p in src.iterdir() if p.is_dir()):
        skill = d / skill_file
        if not skill.is_file():
            rep.error(d.relative_to(ROOT), f"{skill_file} missing")
            continue
        text = skill.read_text()
        # Either markdown with a --- front matter block, or a plain YAML document
        m = re.match(r"^---\n(.*?)\n---", text, re.S)
        try:
            meta = yaml.safe_load(m.group(1) if m else text)
        except yaml.YAMLError:
            meta = None
        if not isinstance(meta, dict) or not meta.get("name"):
            rep.error(skill.relative_to(ROOT), "front matter needs a 'name'")
        body = text[m.end():] if m else text
        refs = {r for r in SKILL_LINK_RE.findall(body) if "://" not in r and not r.startswith("mailto:")}
        for ref in sorted(refs | set(SKILL_PATH_RE.findall(body))):
            target = (d / ref).resolve()
            if not str(target).startswith(str(d.resolve())):
                rep.error(skill.relative_to(ROOT), f"references '{ref}' outside the skill folder")
            elif not target.exists():
                rep.error(skill.relative_to(ROOT), f"references '{ref}', which does not exist")


def lint_control(cfg, values, rep):
    """T0_CONTROL/*.sql: variables resolve, and every object lands in the control schema."""
    if not cfg["control_ddl"]:
        rep.error(cfg["control_dir"], "no control DDL (*.sql) found")
    for rel in cfg["control_ddl"]:
        text = render(read(rel, rep) or "", values, rep, rel)
        for offset, stmt in statements(text):
            m = CREATE_ANY_RE.match(blank_comments(stmt))
            if m and not m.group(1).upper().startswith(cfg["control"].upper()):
                rep.error(f"{rel}:{line_of(text, offset)}",
                          f"'{m.group(1)}' must be in the control schema {cfg['control']} "
                          "(environments.<env>.database/schema)")


def lint(cfg, values, rep):
    stack = Stack()
    lint_control(cfg, values, rep)
    lint_semantic_views(cfg, values, rep, stack)
    for rel in [*sorted(Path(cfg["searches"]).glob("*.sql")), cfg["skills_stage_ddl"]]:
        render(read(rel, rep, optional=True) or "", values, rep, str(rel))   # variables only
    lint_skills(cfg, rep)
    lint_agent(cfg, values, rep, stack)
    return stack


# ── 3-5. Snowflake ───────────────────────────────────────────────────────────
class Session:
    """One Snowflake session; temporary objects live until close()."""

    def __init__(self, connection_name):
        import snowflake.connector
        self.errors = snowflake.connector.errors
        self.dict_cursor = snowflake.connector.DictCursor
        self.conn = snowflake.connector.connect(connection_name=connection_name)

    def run(self, sql):
        """Returns (True, rows as dicts) or (False, error message)."""
        cur = self.conn.cursor(self.dict_cursor)
        try:
            cur.execute(sql)
            return True, cur.fetchall()
        except self.errors.Error as e:
            return False, str(getattr(e, "msg", None) or e).strip()
        finally:
            cur.close()

    def close(self):
        self.conn.close()


def exists(sess, show_sql, name):
    ok, rows = sess.run(show_sql)
    return ok and any(str(r.get("name", "")).upper() == name.upper() for r in rows)


def check_environment(cfg, sess, rep):
    """Database + warehouse exist. Returns the schema to compile in, or None."""
    db = cfg["database"]
    if not exists(sess, f"SHOW DATABASES LIKE {sql_str(db)}", db):
        rep.error("snowflake", f"database {db} does not exist or is not visible to this role")
        return None
    if not exists(sess, f"SHOW WAREHOUSES LIKE {sql_str(cfg['warehouse'])}", cfg["warehouse"]):
        rep.error("snowflake", f"warehouse {cfg['warehouse']} does not exist or is not visible to this role")
    if not exists(sess, f"SHOW DATABASES LIKE {sql_str(cfg['control_database'])}", cfg["control_database"]):
        rep.error("snowflake", f"control database {cfg['control_database']} does not exist or is not visible "
                               "to this role (it holds the deployment history and eval tables)")
    return next((s for s in (cfg["schema"], cfg["staging_schema"])
                 if exists(sess, f"SHOW SCHEMAS LIKE {sql_str(s)} IN DATABASE {db}", s)), None)


def compile_checks(stack, run_id, sess, rep):
    cleanup = []    # semantic views can't be temporary; dropped before the session closes
    try:
        if stack.agent_fqn:
            target = ".".join(re.findall(IDENT, stack.agent_fqn)[:2])
            for where, text in stack.sv_yaml:
                ok, out = sess.run(f"CALL SYSTEM$CREATE_SEMANTIC_VIEW_FROM_YAML({sql_str(target)}, $${text}$$, TRUE)")
                if not ok:
                    rep.error(where, f"semantic view failed: {out}")
        for where, stmt, fqn, (_, end) in stack.sv_ddl:
            temp = ci_name(fqn, run_id)
            ok, out = sess.run(f"CREATE SEMANTIC VIEW {temp}" + stmt[end:])
            if ok:
                cleanup.append(f"DROP SEMANTIC VIEW IF EXISTS {temp}")
            else:
                rep.error(where, f"semantic view failed: {out}")
        for i, (where, spec_text) in enumerate(stack.specs if stack.agent_fqn else []):
            ok, out = sess.run(f"CREATE TEMPORARY AGENT {ci_name(stack.agent_fqn, f'{run_id}_{i}')} "
                               f"FROM SPECIFICATION $${spec_text}$$")
            if not ok:
                rep.error(where, f"Snowflake rejected spec: {out}")
        for wh, where in stack.warehouses.items():
            # quoted names are case-sensitive; unquoted ones are stored upper-case
            name = wh[1:-1] if wh.startswith('"') and wh.endswith('"') else wh.upper()
            if not exists(sess, f"SHOW WAREHOUSES LIKE {sql_str(name)}", name):
                rep.error(where, f"warehouse {wh} does not exist or is not visible to this role")
    finally:
        for sql in cleanup:
            ok, out = sess.run(sql)
            if not ok:
                rep.warn("cleanup", f"{sql} failed: {out}")


def check_tools(stack, sess, rep):
    """Custom tools are deployed before the agent; check the ones the spec references exist."""
    for (kind, ident), where in stack.tool_refs.items():
        db, sch, name = (p.strip('"') for p in ident.split("."))
        ok, rows = sess.run(f"SHOW USER {kind}S LIKE {sql_str(name)} IN SCHEMA {db}.{sch}")
        if not ok or not any(str(r.get("name", "")).upper() == name.upper() for r in rows):
            rep.error(where, f"{kind.lower()} {ident} not found or not visible to this role "
                             "(custom tools must be deployed before the agent)")


def run_pre_validation_sql(cfg, values, sess, rep):
    rel = cfg["pre_validation"]
    text = read(rel, rep, optional=True)
    if text is None:
        return
    text = render(text, values, rep, rel)
    for offset, stmt in statements(text):
        ok, out = sess.run(stmt)
        if not ok:
            rep.error(f"{rel}:{line_of(text, offset)}", out)


def validate(cfg, connection, rep, session_factory=Session):
    run_id = (os.environ.get("GITHUB_RUN_ID") or uuid.uuid4().hex[:8]).upper()

    def values(schema):
        return sql_vars(cfg, schema, deploy_timestamp="VALIDATION")

    try:
        sess = session_factory(connection)
    except Exception as e:     # bad config, auth failure, network
        rep.error("snowflake", f"cannot connect with connection '{connection}': {e}")
        lint(cfg, values(cfg["staging_schema"]), rep)
        return
    try:
        schema = check_environment(cfg, sess, rep)
        # Render into a schema that exists so temporary objects can be created there
        vals = values(schema or cfg["staging_schema"])
        stack = lint(cfg, vals, rep)
        check_tools(stack, sess, rep)
        if schema:
            compile_checks(stack, run_id, sess, rep)
        elif not rep.errors:
            rep.warn("snowflake", "neither target nor staging schema exists yet (first deploy): "
                                  "compile checks skipped; the STG deploy will surface errors")
        run_pre_validation_sql(cfg, vals, sess, rep)
    finally:
        sess.close()     # temporary agents are dropped here


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--env", default=os.environ.get("DEPLOY_ENV") or "dev")
    ap.add_argument("--config", default=None, help="tenant snowflake_config.yaml (default: .github/config/)")
    ap.add_argument("--connection", default=os.environ.get("SNOWFLAKE_DEFAULT_CONNECTION_NAME", "default"),
                    help="connection name in ~/.snowflake/connections.toml or config.toml")
    args = ap.parse_args()

    rep = Report()
    try:
        cfg = load(args.env, args.config)
    except ConfigError as e:
        rep.error("config", str(e))
    else:
        validate(cfg, args.connection, rep)

    for w in rep.warnings:
        print(f"WARN  {w}")
    for e in rep.errors:
        print(f"ERROR {e}")
        if os.environ.get("GITHUB_ACTIONS"):
            print(f"::error::{e}")
    print(f"\npre-validation ({args.env}): {len(rep.errors)} error(s), {len(rep.warnings)} warning(s)")
    return 1 if rep.errors else 0


if __name__ == "__main__":
    sys.exit(main())
