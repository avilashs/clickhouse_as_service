#!/bin/bash
# Tools the benchmark scripts need inside a ClickHouse pod (the server image has none of them).
set -e
export DEBIAN_FRONTEND=noninteractive
apt-get update -qq
apt-get install -y -qq fio jq curl python3 xfsprogs sysstat >/dev/null
mkdir -p /root/bench
echo BOOT-DONE
