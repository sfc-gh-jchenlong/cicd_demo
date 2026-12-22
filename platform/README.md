# data_platforms_deployment_pipeline

Central, versioned (tag e.g. `v1`) deployment logic called by every tenant repo's
workflows through a single action. Scripts run against the tenant checkout: `$TENANT_ROOT`, default the
current directory (actions set it to `$GITHUB_WORKSPACE`).

```
.github/actions/
  snowflake-deployment-actions/   the only entry point for tenant workflows:
      resolve eval (uat/prod: dispatch input > skip-eval label > config default)
      -> pre-validate -> deploy STG (reset) -> eval gate | SKIPPED audit row
      -> job summary / PR comment -> promote (backup, deploy target, tag;
         restore the backup on failure). Open PRs stop before promote.
.github/scripts/
  setup_runner.sh           pip deps, snow CLI, key-pair or password connection
  snowflake_config.py       reads the tenant .github/config/snowflake_config.yaml;
                            owns the fixed tenant folder layout and &{VAR_*} list
  validate_agents.py        pre-validation
  deploy_all.py             deploy one schema (+ tenant post-validation)
  render_semantic_views.py  semantic view YAML rendering
  eval_gate.py              resolve | run | record-skip
  promote.py                backup target -> deploy target -> tag version;
                            on failure restores the target from that backup
  rollback_wrapper.py       manual (operator) rollback: undo a promotion
                            (--deploy-id, --agent-only), --list history
  backup_target.sql         snapshot the target before promotion   } Snowflake Python procedures
  rollback.sql              replay that snapshot onto the target   } run by promote.py /
  tag_version.sql           tag the new agent version              } rollback_wrapper.py
requirements.txt
```
