#!/usr/bin/env python3
"""Agent quality gate: eval config from a Snowflake stage, questions from an existing eval dataset.

    python3 .github/scripts/eval_gate.py resolve     --env prod --input default [--skip-label]
    python3 .github/scripts/eval_gate.py run         --env dev [--schema FINANCE_AGENT_STG]
    python3 .github/scripts/eval_gate.py record-skip --env uat

Evaluation only: GitHub concerns (finding the PR, its labels, PR comments, job
outputs and summaries) live in the workflow / actions. This script reads its
inputs from arguments and writes results to stdout and .tmp/eval/.

Every command first fetches the env's eval_config.yaml from the control schema
(snow stage copy @<control>.EVAL_CONFIG/eval_config.yaml .tmp/eval/ --overwrite;
the config is not in Git) and validates it, unless --eval-config points at an
already fetched file.

Tables and stages are fixed, in the control schema environments.<env>.database/schema
(created by the tenant's T0_CONTROL/eval_tables.sql): EVAL_QUESTIONS (the
questions the dataset was built from, per agent_name), EVAL_RESULTS (one row per
gate run), EVAL_CONFIG (eval_config.yaml) and EVAL_RUN_CONFIG (per-run YAML).

resolve      UAT/PROD run vs skip, first match wins:
               1. --input true|false (workflow_dispatch run_eval; 'default' = no opinion)
               2. --skip-label (the workflow found a 'skip-eval' label on the promoting PR)
               3. run_eval_default in the env's eval_config.yaml (default true)
             DEV/TEST always run (allow_skip false); so does any env whose
             config sets allow_skip: false. Prints true|false on stdout (reason on stderr).
run          Evaluates the agent in --schema (default: the env's staging_schema):
               1. runs SNOWFLAKE EXECUTE_AI_EVALUATION on the existing dataset named
                  in the config (no dataset is created; a new question set = a new
                  dataset, referenced by updating the config on the stage)
               2. per question type: scores are joined back to EVAL_QUESTIONS (this
                  agent's rows) on the question text to get each question's category,
                  then averaged per category (overall is reported, not gated)
               3. gate: every category in `thresholds` must meet its threshold;
                  a gated category with no scored questions fails
               4. writes a row to EVAL_RESULTS (PASS | FAIL) with config MD5,
                  .tmp/eval/result.json and .tmp/eval/summary.md (markdown table)
             Exits 1 on FAIL, so the promote job does not run.
record-skip  Asserts a skip is allowed, then writes a SKIPPED row (actor, sha)
             to EVAL_RESULTS and .tmp/eval/summary.md.

eval_config.yaml (one per env stage; each env's file holds that env's values):
    agent: FINANCE_AGENT
    metric: answer_correctness            # or metrics: [{name, version}, ...]; `metric` is gated
    dataset: DB.SCHEMA.FINANCE_EVAL_DS    # existing Snowflake eval dataset
    thresholds: {easy: 0.95, medium: 0.85, hard: 0.70}   # one per question type
    run_eval_default: true                # uat/prod only
    allow_skip: true                      # uat/prod only; dev/test can never skip

Connection: --connection / $SNOWFLAKE_DEFAULT_CONNECTION_NAME (default "default").
Audit fields (set by GitHub Actions, local fallbacks): GITHUB_SHA, GITHUB_ACTOR, GITHUB_RUN_ID.
"""
import argparse
import datetime
import hashlib
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))
from snowflake_config import ConfigError, load  # noqa: E402

# Tenant repo checkout (these scripts live in the central pipeline repo)
ROOT = Path(os.environ.get("TENANT_ROOT") or os.getcwd()).resolve()
os.chdir(ROOT)   # config and artifact paths are relative to the tenant repo
TMP = ROOT / ".tmp" / "eval"
FQN = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]*\.[A-Za-z_][A-Za-z0-9_$]*\.[A-Za-z_][A-Za-z0-9_$]*$")
IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]*$")
NO_SKIP_ENVS = ("dev", "test")
FINAL = ("COMPLETED", "CANCELLED", "FAILED")


class GateError(Exception):
    pass


def gh_error(msg):
    print(f"::error::{msg}" if os.environ.get("GITHUB_ACTIONS") else f"ERROR {msg}", file=sys.stderr)


def write_summary(markdown):
    """Markdown for the workflow to post (job summary / PR comment)."""
    TMP.mkdir(parents=True, exist_ok=True)
    (TMP / "summary.md").write_text(markdown + "\n")


def git_sha():
    return os.environ.get("GITHUB_SHA") or subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True, text=True).stdout.strip() or "unknown"


def actor():
    return os.environ.get("GITHUB_ACTOR") or os.environ.get("USER") or "unknown"


# ── Config ───────────────────────────────────────────────────────────────────
def fetch_config(tenant):
    stage, name = tenant["eval_config_stage"], tenant["eval_config_file"]
    TMP.mkdir(parents=True, exist_ok=True)
    cmd = ["snow", "stage", "copy", f"@{stage}/{name}", str(TMP) + "/", "--overwrite"]
    if os.environ.get("SNOWFLAKE_DEFAULT_CONNECTION_NAME"):
        cmd += ["--connection", os.environ["SNOWFLAKE_DEFAULT_CONNECTION_NAME"]]
    print("  " + " ".join(cmd), file=sys.stderr)   # stderr: resolve's stdout is its answer
    res = subprocess.run(cmd, capture_output=True, text=True)
    path = TMP / name
    if res.returncode != 0 or not path.is_file():
        raise GateError(f"cannot fetch @{stage}/{name} (needs READ on the stage): {res.stderr.strip() or res.stdout.strip()}")
    return path


def load_config(tenant, path=None):
    """The env's eval_config.yaml (fetched from its stage unless `path` is given), validated."""
    path = Path(path) if path else fetch_config(tenant)
    raw = path.read_bytes()
    md5 = hashlib.md5(raw).hexdigest()
    try:
        cfg = yaml.safe_load(raw) or {}
    except yaml.YAMLError as e:
        raise GateError(f"{path}: invalid YAML: {e}")
    env = tenant["env"]

    agent = str(cfg.get("agent") or tenant["agent_object"])
    if agent.upper() != tenant["agent_object"].upper():
        raise GateError(f"eval config is for agent {agent}, snowflake_config deploys {tenant['agent_object']}")
    metrics = cfg.get("metrics") or [{"name": cfg.get("metric", "answer_correctness")}]
    metrics = [m if isinstance(m, dict) else {"name": m} for m in metrics]
    out = {
        "path": str(path), "md5": md5, "env": env, "agent": agent.upper(),
        "metric": str(cfg.get("metric") or metrics[0]["name"]), "metrics": metrics,
        "dataset": str(cfg.get("dataset", "")).upper(),
        # Fixed control-schema objects (T0_CONTROL/eval_tables.sql)
        "dataset_table": tenant["eval_questions"],
        "results_table": tenant["eval_results"],
        "run_stage": tenant["eval_run_stage"],
        # DEV/TEST can never skip, whatever the file says
        "allow_skip": bool(cfg.get("allow_skip", env not in NO_SKIP_ENVS)) and env not in NO_SKIP_ENVS,
        "run_eval_default": bool(cfg.get("run_eval_default", True)),
        "thresholds": {str(k).lower(): float(v) for k, v in (cfg.get("thresholds") or {}).items()},
        "timeout_seconds": int(cfg.get("timeout_seconds") or 1800),
        "poll_seconds": int(cfg.get("poll_seconds") or 20),
    }
    if not FQN.match(out["dataset"]):
        raise GateError(f"{path}: dataset must be DB.SCHEMA.NAME, got '{out['dataset']}'")
    stale = [k for k in ("dataset_table", "results_table", "query_column", "category_column") if k in cfg]
    if stale:
        print(f"WARN {path}: {', '.join(stale)} no longer read; the control schema tables "
              f"{tenant['eval_questions']} / {tenant['eval_results']} are used", file=sys.stderr)
    if not out["thresholds"]:
        raise GateError(f"{path}: thresholds is empty (one per question type, e.g. easy/medium/hard)")
    if "environments" in cfg:
        print(f"WARN {path}: 'environments' is no longer read; each stage's file holds its own env's values",
              file=sys.stderr)
    return out


# ── Snowflake ────────────────────────────────────────────────────────────────
def connect(args, tenant):
    import snowflake.connector
    return snowflake.connector.connect(connection_name=args.connection, database=tenant["database"],
                                       warehouse=tenant["warehouse"])


def write_result(conn, cfg, run_id, status, scores):
    conn.cursor().execute(
        f"INSERT INTO {cfg['results_table']} (run_id, env, agent_name, dataset, git_sha, actor, "
        "status, config_md5, scores, run_at) SELECT %s, %s, %s, %s, %s, %s, %s, %s, PARSE_JSON(%s), CURRENT_TIMESTAMP()",
        (run_id, cfg["env"], cfg["agent"], cfg["dataset"], git_sha(), actor(),
         status, cfg["md5"], json.dumps(scores)))


def run_evaluation(conn, tenant, cfg, schema, run_id):
    db = tenant["database"]
    agent_fqn = f"{db}.{schema}.{cfg['agent']}"
    tag = re.sub(r"[^A-Za-z0-9_]", "_", run_id).upper()
    cur = conn.cursor()
    cur.execute(f"USE SCHEMA {db}.{schema}")    # evaluations run in the session's schema

    # 1. Question type of every question, from the table the dataset was built from.
    #    Results only carry the question text, so that is the join key.
    q, c = "input_query", "category"
    categories = f"""SELECT {q} AS query, LOWER(MIN({c})) AS category, COUNT(DISTINCT LOWER({c})) AS n_categories
                     FROM {cfg['dataset_table']} WHERE UPPER(agent_name) = '{cfg['agent']}' GROUP BY {q}"""
    clash = cur.execute(f"SELECT COUNT(*) FROM ({categories}) WHERE n_categories > 1").fetchone()[0]
    if clash:
        raise GateError(f"{clash} question(s) in {cfg['dataset_table']} have more than one {c}; "
                        "per-category scores need one category per question text")

    # 2. EXECUTE_AI_EVALUATION on the existing dataset (no `dataset:` block, so nothing is created)
    eval_yaml = {
        "evaluation": {
            "agent_params": {"agent_name": agent_fqn, "agent_type": "CORTEX AGENT", "agent_version": "DEFAULT"},
            "run_params": {"label": f"{cfg['env']} gate {git_sha()[:7]}",
                           "description": f"eval_gate.py {run_id} dataset {cfg['dataset']}"},
            "source_metadata": {"type": "dataset", "dataset_name": cfg["dataset"]},
        },
        "metrics": cfg["metrics"],
    }
    TMP.mkdir(parents=True, exist_ok=True)
    local = TMP / f"{tag}.yaml"
    local.write_text(yaml.safe_dump(eval_yaml, sort_keys=False))
    cur.execute(f"PUT 'file://{local}' @{cfg['run_stage']} AUTO_COMPRESS = FALSE OVERWRITE = TRUE")
    path = f"@{cfg['run_stage']}/{local.name}"
    params = f"OBJECT_CONSTRUCT('run_name', '{tag}')"

    # 3. Start + poll (PARTIALLY_COMPLETED can be transient; only accept it at timeout)
    print(f"Evaluating {agent_fqn} on dataset {cfg['dataset']}, run {tag}")
    cur.execute(f"CALL EXECUTE_AI_EVALUATION('START', {params}, '{path}')")
    status, deadline = "STARTED", time.time() + cfg["timeout_seconds"]
    while time.time() < deadline and status not in FINAL:
        time.sleep(cfg["poll_seconds"])
        row = cur.execute(f"CALL EXECUTE_AI_EVALUATION('STATUS', {params}, '{path}')")
        status = dict(zip([c[0].upper() for c in cur.description], row.fetchone()))["STATUS"]
        print(f"  status: {status}")

    # 4. Average score per question type (+ overall), ignoring records the judge couldn't score.
    #    A question missing from dataset_table lands in 'uncategorised'.
    rows = []
    if status in ("COMPLETED", "PARTIALLY_COMPLETED"):
        rows = cur.execute(f"""
            WITH scored AS (
                SELECT r.metric_name, COALESCE(q.category, 'uncategorised') AS category, r.eval_agg_score
                FROM TABLE(SNOWFLAKE.LOCAL.GET_AI_EVALUATION_DATA(%s, %s, %s, 'CORTEX AGENT', %s)) r
                LEFT JOIN ({categories}) q ON q.query = r.input
                WHERE r.error IS NULL
                  AND COALESCE(r.metric_calls[0]:criteria::STRING, '') NOT LIKE '%%Evaluation failed%%')
            SELECT metric_name, category, AVG(eval_agg_score) AS score, COUNT(*) AS n, GROUPING(category) AS is_total
            FROM scored
            GROUP BY GROUPING SETS ((metric_name), (metric_name, category))
        """, (db, schema, cfg["agent"], tag)).fetchall()
    scores = {}
    for metric, category, score, n, is_total in rows:
        scores.setdefault(metric, {})["overall" if is_total else category] = {"score": round(float(score), 4),
                                                                              "n": int(n)}
    question_count = (scores.get(cfg["metric"], {}).get("overall") or {}).get("n", 0)
    return {"run_name": tag, "status": status, "agent": agent_fqn, "question_count": question_count,
            "scores": scores, "results_query": (
                f"SELECT * FROM TABLE(SNOWFLAKE.LOCAL.GET_AI_EVALUATION_DATA("
                f"'{db}', '{schema}', '{cfg['agent']}', 'CORTEX AGENT', '{tag}'))")}


def apply_gate(cfg, result):
    """Each question type in `thresholds` must meet its threshold. Overall is reported, not gated."""
    primary = result["scores"].get(cfg["metric"], {})
    checks = []
    for category, threshold in cfg["thresholds"].items():
        got = primary.get(category) or {}
        checks.append({"category": category, "score": got.get("score"), "n": got.get("n", 0),
                       "threshold": threshold,
                       "passed": got.get("score") is not None and got["score"] >= threshold})
    # Scored categories without a threshold are shown but not gated
    ungated = {k: v for k, v in primary.items() if k != "overall" and k not in cfg["thresholds"]}
    completed = result["status"] in ("COMPLETED", "PARTIALLY_COMPLETED") and bool(primary)
    gate = "PASS" if completed and all(c["passed"] for c in checks) else "FAIL"
    reason = (None if gate == "PASS" else
              f"evaluation did not complete (status {result['status']})" if not completed else
              "; ".join(f"{c['category']} {c['score']} < {c['threshold']}" if c["score"] is not None
                        else f"{c['category']}: no scored questions" for c in checks if not c["passed"]))
    return gate, reason, checks, ungated


def markdown(cfg, result, gate, reason, checks, ungated):
    fmt = lambda v: "n/a" if v is None else f"{v:.2f}"
    overall = result["scores"].get(cfg["metric"], {}).get("overall") or {}
    lines = [f"## Evaluation Results — {cfg['agent']} ({cfg['env']}): {'✅ PASS' if gate == 'PASS' else '❌ FAIL'}", "",
             f"Dataset **{cfg['dataset']}** ({result['question_count']} scored questions) · "
             f"metric `{cfg['metric']}` · config MD5 `{cfg['md5'][:12]}`", "",
             "| Question type | Questions | Score | Threshold | Status |", "| --- | --- | --- | --- | --- |"]
    for c in checks:
        lines.append(f"| {c['category']} | {c['n']} | {fmt(c['score'])} | {fmt(c['threshold'])} | "
                     f"{'PASS' if c['passed'] else 'FAIL'} |")
    for category, got in sorted(ungated.items()):
        lines.append(f"| {category} | {got['n']} | {fmt(got['score'])} | — | not gated |")
    lines.append(f"| overall | {overall.get('n', 0)} | {fmt(overall.get('score'))} | — | not gated |")
    if reason:
        lines += ["", f"**Gate failed:** {reason}", "",
                  "The staged build is not promoted; the target schema keeps the previous version."]
    lines += ["", f"*Run `{result['run_name']}` · status `{result['status']}` · sha `{git_sha()[:7]}`*"]
    return "\n".join(lines)


# ── Commands ─────────────────────────────────────────────────────────────────
def cmd_resolve(args, tenant):
    cfg = load_config(tenant, args.eval_config)
    choice = (args.input or "default").lower()
    if choice not in ("default", "true", "false"):
        raise GateError(f"--input must be default, true or false, got '{args.input}'")
    if choice != "default":
        run, why = choice == "true", f"workflow_dispatch input run_eval={choice}"
    elif args.skip_label:
        run, why = False, "'skip-eval' label on the promoting PR"
    else:
        run, why = cfg["run_eval_default"], f"run_eval_default={str(cfg['run_eval_default']).lower()} in {Path(cfg['path']).name}"
    if not run and not cfg["allow_skip"]:
        print(f"Eval cannot be skipped in {tenant['env']} (requested by {why}); running it", file=sys.stderr)
        run, why = True, f"skip not allowed in {tenant['env']}"
    print(f"run_eval={str(run).lower()} ({why})", file=sys.stderr)
    print(str(run).lower())     # stdout: the only thing the workflow reads
    return 0


def cmd_record_skip(args, tenant):
    cfg = load_config(tenant, args.eval_config)
    if not cfg["allow_skip"]:
        raise GateError(f"eval cannot be skipped in env '{tenant['env']}'")
    stamp = os.environ.get("GITHUB_RUN_ID") or f"{datetime.datetime.now(datetime.timezone.utc):%Y%m%dT%H%M%SZ}"
    run_id = f"{tenant['env']}-skip-{stamp}"
    conn = connect(args, tenant)
    try:
        write_result(conn, cfg, run_id, "SKIPPED", {"reason": args.reason or "eval skipped", "thresholds": cfg["thresholds"]})
    finally:
        conn.close()
    msg = f"Eval SKIPPED for {tenant['env']} by {actor()} (sha `{git_sha()[:7]}`, config MD5 `{cfg['md5'][:12]}`)"
    print(msg)
    write_summary(f"⚠️ {msg}")
    return 0


def cmd_run(args, tenant):
    cfg = load_config(tenant, args.eval_config)
    schema = args.schema or tenant["staging_schema"]
    if not IDENT.match(schema):
        raise GateError(f"invalid schema '{schema}'")
    run_id = (f"{tenant['env']}-{os.environ.get('GITHUB_RUN_ID', '')}-{os.environ.get('GITHUB_RUN_ATTEMPT', '')}"
              if os.environ.get("GITHUB_RUN_ID") else
              f"{tenant['env']}-{datetime.datetime.now(datetime.timezone.utc):%Y%m%dT%H%M%SZ}-{git_sha()[:7]}")
    conn = connect(args, tenant)
    try:
        try:
            result = run_evaluation(conn, tenant, cfg, schema, run_id)
        except GateError:
            raise
        except Exception as e:   # Snowflake error during the run: record FAIL, then stop
            write_result(conn, cfg, run_id, "FAIL", {"error": str(e)})
            raise GateError(f"evaluation error: {e}")
        gate, reason, checks, ungated = apply_gate(cfg, result)
        write_result(conn, cfg, run_id, gate, {
            "run_name": result["run_name"], "status": result["status"], "metric": cfg["metric"],
            "scores": result["scores"], "checks": checks, "reason": reason,
            "question_count": result["question_count"], "agent": result["agent"]})
    finally:
        conn.close()

    report = {**result, "env": tenant["env"], "gate": gate, "reason": reason, "checks": checks,
              "dataset": cfg["dataset"], "config_md5": cfg["md5"], "git_sha": git_sha()}
    TMP.mkdir(parents=True, exist_ok=True)
    (TMP / "result.json").write_text(json.dumps(report, indent=2))
    md = markdown(cfg, result, gate, reason, checks, ungated)
    write_summary(md)
    print(md)
    if gate != "PASS":
        gh_error(f"Eval gate FAILED for {cfg['agent']} in {tenant['env']}: {reason}")
        return 1
    return 0


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("command", choices=["resolve", "run", "record-skip"])
    ap.add_argument("--env", default=os.environ.get("DEPLOY_ENV") or "dev")
    ap.add_argument("--config", default=None, help="tenant snowflake_config.yaml (default: .github/config/)")
    ap.add_argument("--eval-config", default=None, help="already fetched eval_config.yaml (skips the stage fetch)")
    ap.add_argument("--connection", default=os.environ.get("SNOWFLAKE_DEFAULT_CONNECTION_NAME", "default"))
    ap.add_argument("--schema", help="run: schema of the agent under test (default: staging_schema)")
    ap.add_argument("--input", help="resolve: workflow_dispatch run_eval (default | true | false)")
    ap.add_argument("--skip-label", action="store_true",
                    help="resolve: the promoting PR has the 'skip-eval' label (looked up by the workflow)")
    ap.add_argument("--reason", help="record-skip: free text stored with the SKIPPED row")
    args = ap.parse_args()

    try:
        tenant = load(args.env, args.config)
        return {"resolve": cmd_resolve, "run": cmd_run,
                "record-skip": cmd_record_skip}[args.command](args, tenant)
    except (ConfigError, GateError) as e:
        gh_error(str(e))
        return 1


if __name__ == "__main__":
    sys.exit(main())
