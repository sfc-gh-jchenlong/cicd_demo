#!/usr/bin/env bash
# =============================================================================
# Runner setup for .github/actions/snowflake-deployment-actions:
#   - Python deps for the pipeline scripts (requirements.txt of this repo),
#     from $PIP_INDEX_URL when set (e.g. the Artifactory PyPI remote)
#   - Snowflake CLI
#   - connection "default" for snow CLI + Python connector
#
# Env: SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER and one of SNOWFLAKE_PASSWORD /
# SNOWFLAKE_PRIVATE_KEY (key-pair wins if both are set); optional
# SNOWFLAKE_PRIVATE_KEY_PASSPHRASE, SNOWFLAKE_ROLE, SNOWFLAKE_WAREHOUSE
# =============================================================================
set -euo pipefail

SCRIPTS=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$SCRIPTS/../.." && pwd)

[[ -n "${PIP_INDEX_URL:-}" ]] || unset PIP_INDEX_URL
python3 -m pip install --quiet --disable-pip-version-check -r "$REPO/requirements.txt"
command -v snow > /dev/null || python3 -m pip install --quiet --disable-pip-version-check snowflake-cli

for v in SNOWFLAKE_ACCOUNT SNOWFLAKE_USER; do
  [[ -n "${!v:-}" ]] || { echo "::error::$v is not set (configure the GitHub secret)" >&2; exit 1; }
done
if [[ -z "${SNOWFLAKE_PRIVATE_KEY:-}" && -z "${SNOWFLAKE_PASSWORD:-}" ]]; then
  echo "::error::set snowflake_password or snowflake_private_key" >&2; exit 1
fi

if [[ -n "${SNOWFLAKE_PRIVATE_KEY:-}" ]]; then
  export SNOWFLAKE_KEY_FILE="${RUNNER_TEMP:-/tmp}/snowflake_key.p8"
  printf '%s\n' "$SNOWFLAKE_PRIVATE_KEY" > "$SNOWFLAKE_KEY_FILE"
  chmod 600 "$SNOWFLAKE_KEY_FILE"
fi

# Written by Python so secrets are quoted safely (JSON strings are valid TOML basic strings)
mkdir -p ~/.snowflake
python3 - > ~/.snowflake/config.toml <<'PY'
import json, os
e = os.environ.get
conn = {"account": e("SNOWFLAKE_ACCOUNT"), "user": e("SNOWFLAKE_USER")}
if e("SNOWFLAKE_KEY_FILE"):
    conn.update(authenticator="SNOWFLAKE_JWT", private_key_file=e("SNOWFLAKE_KEY_FILE"))
    if e("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"):
        conn["private_key_passphrase"] = e("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE")
else:
    conn["password"] = e("SNOWFLAKE_PASSWORD")
for key in ("ROLE", "WAREHOUSE"):
    if e(f"SNOWFLAKE_{key}"):
        conn[key.lower()] = e(f"SNOWFLAKE_{key}")
print('default_connection_name = "default"\n[connections.default]')
for k, v in conn.items():
    print(f"{k} = {json.dumps(v)}")
PY
chmod 600 ~/.snowflake/config.toml

snow connection test --connection default > /dev/null
echo "Snowflake connection OK ($SNOWFLAKE_USER)"
