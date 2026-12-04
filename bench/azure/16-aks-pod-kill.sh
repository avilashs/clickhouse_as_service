#!/bin/bash
# Runs inside the AKS command channel (kubectl available). Kills the pod of replica 2 (with its 5 Azure disks) while a writer on replica 0
# inserts with insert_quorum=2, and measures how long the pod takes to be Ready again and the replica to catch up.
P0=chi-bench-bench-0-0-0; P2=chi-bench-bench-0-2-0
q() { kubectl exec -n ch $1 -c clickhouse -- clickhouse-client -q "$2"; }
echo "rows before: $(q $P0 "SELECT count() FROM bench.ingest")"
kubectl cp 16a-writer.sh ch/$P0:/tmp/16a-writer.sh -c clickhouse
kubectl exec -n ch $P0 -c clickhouse -- bash -c 'rm -f /tmp/w.log; nohup bash /tmp/16a-writer.sh >/dev/null 2>&1 &'
sleep 20
echo "$(date +%T) deleting $P2"; T0=$(date +%s)
OLD=$(kubectl get pod -n ch $P2 -o jsonpath='{.metadata.uid}')
kubectl delete pod -n ch $P2 --wait=false
until [ "$(kubectl get pod -n ch $P2 -o jsonpath='{.metadata.uid}' 2>/dev/null)" != "$OLD" ] && [ "$(kubectl get pod -n ch $P2 -o jsonpath='{.status.containerStatuses[?(@.name=="clickhouse")].ready}' 2>/dev/null)" = "true" ]; do sleep 3; [ $(( $(date +%s)-T0 )) -gt 900 ] && echo "NOT READY AFTER 900 s" && break; done
echo "$(date +%T) pod Ready again after $(( $(date +%s)-T0 )) s"
until q $P2 "SYSTEM SYNC REPLICA bench.ingest LIGHTWEIGHT" >/dev/null 2>&1; do sleep 3; done
echo "$(date +%T) replica caught up after $(( $(date +%s)-T0 )) s"
sleep 15
kubectl exec -n ch $P0 -c clickhouse -- bash -c 'kill $(cat /tmp/w.pid); sleep 2; cat /tmp/w.log'
for p in 0 1 2; do q chi-bench-bench-0-$p-0 "SELECT hostName(), count() FROM bench.ingest FORMAT TSV"; done
kubectl get pod -n ch $P2 -o jsonpath='{.status.containerStatuses[?(@.name=="clickhouse")].restartCount}{" restarts; node "}{.spec.nodeName}{"\n"}'
echo KILL-DONE
