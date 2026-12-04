#!/bin/bash
# Run avilashs/query_optimizer@8f5454d9327188e109cf8ee74a857f7582614ab0 in REPORT-ONLY mode (god mode off, never applies anything) against the ClickHouse pod it runs in,
# with two Azure AI Foundry deployments as the recommending LLMs and gpt-5.3-chat as judge. Literals are redacted before they go to an LLM.
# Needs /root/.foundry-key (placed by the driver). Output: /root/bench/qopt-run.txt and /root/bench/qopt-report.json.
set -uo pipefail
C="clickhouse-client"
mkdir -p /root/bench; cd /root/bench
OPW=$(head -c 24 /dev/urandom | base64 | tr -dc A-Za-z0-9 | head -c 20)
$C -q "DROP USER IF EXISTS optimizer"
$C -q "CREATE USER optimizer IDENTIFIED WITH sha256_password BY '$OPW' HOST IP '127.0.0.1'"
$C -q "GRANT SELECT ON bench.* TO optimizer"
for t in query_log tables columns data_skipping_indices projections parts databases; do $C -q "GRANT SELECT ON system.\$t TO optimizer"; done
$C -q "CREATE SETTINGS PROFILE IF NOT EXISTS optimizer_profile SETTINGS readonly = 2, max_execution_time = 60, max_memory_usage = 3000000000, max_threads = 2 TO optimizer"
apt-get install -y -qq python3-venv git >/dev/null 2>&1
python3 -m venv /opt/qopt && /opt/qopt/bin/pip install -q --upgrade pip
/opt/qopt/bin/pip install -q "git+https://github.com/avilashs/query_optimizer.git@8f5454d9327188e109cf8ee74a857f7582614ab0" clickhouse-connect pyyaml 2>&1 | tail -2
export QO_CH_PASSWORD="$OPW" AZURE_AI_API_KEY="$(cat /root/.foundry-key)"
cat > qopt.yaml <<'YAML'
database: {type: clickhouse, host: 127.0.0.1, port: 8123, user: optimizer, password: "${QO_CH_PASSWORD}", database: bench, schemas: [bench], statement_timeout_s: 90}
collection:
  metrics: [cpu, time, memory]
  top_n: 4
  lookback_hours: 48
  exclude_patterns: ['system\.', 'INSERT INTO', 'CREATE ', 'DROP ', 'SYSTEM ']
privacy: {redact_literals: true}
llms:
- name: gpt-5.3-chat
  provider: azure_foundry
  model: gpt-5.3-chat
  endpoint: https://avila-mmre0vcx-eastus2.cognitiveservices.azure.com
  api_key: "${AZURE_AI_API_KEY}"
  api_version: 2025-04-01-preview
  max_tokens: 8000
  timeout: 300
  options: {mode: azure_openai, deployment: gpt-5.3-chat, max_tokens_param: max_completion_tokens, omit_temperature: true}
- name: model-router
  provider: azure_foundry
  model: model-router
  endpoint: https://avila-mmre0vcx-eastus2.cognitiveservices.azure.com
  api_key: "${AZURE_AI_API_KEY}"
  api_version: 2025-04-01-preview
  max_tokens: 8000
  timeout: 300
  options: {mode: azure_openai, deployment: model-router, max_tokens_param: max_completion_tokens, omit_temperature: true}
ranker: {strategy: llm, use: gpt-5.3-chat}
apply: {god_mode: false, dry_run: true}
notifiers:
- {type: console}
- {type: file, options: {path: /root/bench/qopt-report.json}}
state: {enabled: true, path: /root/bench/qopt-state.db}
YAML
echo "== test-llms"; /opt/qopt/bin/qopt test-llms -c qopt.yaml 2>&1 | tail -6
echo "== run (report only)"; /opt/qopt/bin/qopt run -c qopt.yaml > qopt-run.txt 2>&1; echo "run exit $?"; wc -c qopt-run.txt
echo QOPT-FOUNDRY-DONE
