#!/usr/bin/env bash
# Bring the local stack back after a VM or Docker restart: dockerd, the kind nodes (their
# addresses are pinned by cell-up.sh), Postgres, host sysctls, Temporal, API and worker, then
# restart the pods that cache node or service addresses (Envoy Gateway's xDS, the operator).
set -euo pipefail
cd "$(dirname "$0")/.."
BASALT_HOME=${BASALT_HOME:-/var/lib/basalt}
CLUSTER=${KIND_CLUSTER:-basalt-cell1}
export PATH=/root/bin:$PATH

if ! docker info >/dev/null 2>&1; then
  nohup dockerd >> "$BASALT_HOME/logs/dockerd.log" 2>&1 &
  until docker info >/dev/null 2>&1; do sleep 1; done
fi
docker start $(kind get nodes --name "$CLUSTER") basalt-pg >/dev/null
sysctl -w fs.inotify.max_user_instances=1024 fs.inotify.max_user_watches=1048576 >/dev/null
until kubectl get nodes >/dev/null 2>&1; do sleep 2; done
kubectl wait --for=condition=Ready nodes --all --timeout=300s >/dev/null

# etcd answers slowly for a while after the nodes start: retry the restarts
for i in 1 2 3 4 5; do
  kubectl -n envoy-gateway-system rollout restart deploy >/dev/null 2>&1 &&
    kubectl -n kube-system rollout restart deploy/clickhouse-operator >/dev/null 2>&1 && break
  sleep 15
done
kubectl -n envoy-gateway-system rollout status deploy --timeout=300s >/dev/null
# kube-router pods can fail their liveness probe while the node is still busy and then sit in
# back-off: recreate those once the node has settled
sleep 30
kubectl -n kube-system get pods -l k8s-app=kube-router --no-headers | awk '$3=="CrashLoopBackOff"{print $1}' |
  xargs -r kubectl -n kube-system delete pod >/dev/null
kubectl -n kube-system rollout status ds/kube-router --timeout=300s >/dev/null

# Temporal last: started while the nodes boot, its dev server passed the health check and then
# exited when its internal worker timed out. Start it, and check it is still up a while later.
for attempt in 1 2 3; do
  if ! pgrep -f "temporal server start-dev" >/dev/null; then
    nohup temporal server start-dev --headless --db-filename "$BASALT_HOME/temporal.db" --port 7233 --ui-port 8233 \
      --log-level warn >> "$BASALT_HOME/logs/temporal.log" 2>&1 &
  fi
  for i in $(seq 1 60); do temporal operator cluster health >/dev/null 2>&1 && break; sleep 2; done
  sleep 20
  temporal operator cluster health >/dev/null 2>&1 && pgrep -f "temporal server start-dev" >/dev/null && break
  echo "temporal did not stay up (attempt $attempt); starting it again" >&2
done
hack/restart.sh api worker
echo "stack recovered"
