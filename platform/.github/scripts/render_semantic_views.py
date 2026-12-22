"""
Render semantic_views/deploy.sql once per semantic view YAML into a single SQL file.

deploy.sql is the per-view template. Placeholders use the SnowSQL syntax &{VAR_NAME}
(<% x %> still accepted), with the names from snowflake_config.sql_vars(), e.g.:
    &{VAR_DATABASE_NAME} &{VAR_SCHEMA_NAME} &{VAR_SOURCE_SCHEMA_NAME} &{VAR_WAREHOUSE_NAME}
    &{VAR_SV_YAML}                                         -> the YAML file contents
The YAML may itself use &{VAR_DATABASE_NAME} / &{VAR_SOURCE_SCHEMA_NAME} for base_table
references,
so source tables resolve by FQN while the view lands in the STG or target schema.

Rendering happens here (not via `snow sql -D`) because whole YAML documents are
too large / quote-heavy to pass safely as command-line variables.

Usage:
    python3 .github/scripts/render_semantic_views.py --dir semantic_views --out /tmp/sv.sql \
        --var VAR_DATABASE_NAME=START_DEV --var VAR_SCHEMA_NAME=FINANCE_AGENT_STG ...
"""

import argparse
import glob
import os
import re
import sys

# Same two syntaxes the snow CLI supports for -D variables
PLACEHOLDER = re.compile(r"<%\s*(\w+)\s*%>|&\{\s*(\w+)\s*\}")


def render(text: str, values: dict, src: str) -> str:
    def sub(m):
        key = m.group(1) or m.group(2)
        if key not in values:
            sys.exit(f"render_semantic_views: undefined variable '{key}' in {src}")
        return values[key]
    return PLACEHOLDER.sub(sub, text)


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--dir", required=True)
    p.add_argument("--template", default=None, help="default: <dir>/deploy.sql")
    p.add_argument("--out", required=True)
    p.add_argument("--var", action="append", default=[], help="key=value")
    args = p.parse_args()

    values = dict(v.split("=", 1) for v in args.var)
    template_path = args.template or os.path.join(args.dir, "deploy.sql")
    with open(template_path) as fh:
        template = fh.read()

    files = sorted(glob.glob(os.path.join(args.dir, "*.yml")) + glob.glob(os.path.join(args.dir, "*.yaml")))
    if not files:
        sys.exit(f"render_semantic_views: no *.yml files in {args.dir}")

    chunks = []
    for f in files:
        with open(f) as fh:
            sv_yaml = render(fh.read(), values, f)
        if "$$" in sv_yaml:
            sys.exit(f"render_semantic_views: {f} contains '$$', which breaks the dollar-quoted CALL")
        # Drop full-line SQL comments so placeholders mentioned in the template
        # header are not expanded into (multi-line) YAML outside the CALL
        body = "\n".join(l for l in template.splitlines() if not l.lstrip().startswith("--"))
        chunks.append(f"-- source: {f}\n" + render(body, {**values, "VAR_SV_YAML": sv_yaml}, template_path))
        print(f"  rendered {f}", file=sys.stderr)

    with open(args.out, "w") as fh:
        fh.write("\n".join(chunks))


if __name__ == "__main__":
    main()
