#!/usr/bin/env python3
"""Drive the AKS benchmark cluster through the ARM REST API only (the sandbox cannot reach the AKS API server).

  aks.py status | delete
  aks.py k '<shell command with kubectl>' [file ...]   run it inside the cluster (ARM "command invoke"); files are shipped into its working dir
  aks.py bg <pod> <script> [args]                      copy a script into a ClickHouse pod and run it detached; output in /tmp/<script>.log
  aks.py cat <pod> <path>                              print a file from a pod
An ARM bearer token is injected by the sandbox network proxy; from a laptop add an Authorization header.
"""
import base64, io, json, os, sys, time, urllib.request, urllib.error, zipfile

SUB = os.environ.get("AZ_SUBSCRIPTION", "e774ba68-f476-4f26-a9dd-8474c0de8cb6")
RG = os.environ.get("AZ_RG", "rg-chbench-aks")
NAME = os.environ.get("AZ_AKS", "chbench-aks")
# AZ_TOKEN_FILE: a file holding an ARM bearer token, for when the proxy does not add one
TOKEN_FILE = os.environ.get("AZ_TOKEN_FILE")
ARM = "https://management.azure.com"


def call(method, url, body=None):
    if url.startswith("/"):
        url = ARM + url
    headers = {"Content-Type": "application/json"}
    if TOKEN_FILE:
        headers["Authorization"] = "Bearer " + open(TOKEN_FILE).read().strip()
    req = urllib.request.Request(url, method=method, data=None if body is None else json.dumps(body).encode(), headers=headers)
    for attempt in range(5):  # connection resets happen; ARM GETs and these PUTs are idempotent
        try:
            r = urllib.request.urlopen(req, timeout=180)
            raw = r.read()
            return r.status, (json.loads(raw) if raw else {}), r.headers
        except urllib.error.HTTPError:
            break
        except (urllib.error.URLError, ConnectionError, TimeoutError):
            if attempt == 4:
                raise
            time.sleep(5 * (attempt + 1))
    try:
        r = urllib.request.urlopen(req, timeout=180)
        raw = r.read()
        return r.status, (json.loads(raw) if raw else {}), r.headers
    except urllib.error.HTTPError as e:
        raw = e.read()
        try:
            return e.code, json.loads(raw), e.headers
        except Exception:
            return e.code, {"raw": raw.decode()[:400]}, e.headers


def invoke(command, files=(), timeout=1500):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
        for f in files:
            z.write(f, os.path.basename(f))
    body = {"command": command}
    if files:
        body["context"] = base64.b64encode(buf.getvalue()).decode()
    path = f"/subscriptions/{SUB}/resourceGroups/{RG}/providers/Microsoft.ContainerService/managedClusters/{NAME}/runCommand?api-version=2024-05-01"
    for _ in range(30):
        st, b, h = call("POST", path, body)
        if st != 409:
            break
        time.sleep(10)
    if st not in (200, 202):
        return 99, f"start failed {st}: {b}"
    loc = h.get("Location")
    t0 = time.time()
    while st == 202 and time.time() - t0 < timeout:
        time.sleep(8)
        st, b, h = call("GET", loc)
    p = b.get("properties", {})
    return p.get("exitCode", 98), p.get("logs", json.dumps(b)[:500])


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else sys.exit(__doc__)
    rg = f"/subscriptions/{SUB}/resourcegroups/{RG}"
    if cmd == "status":
        st, b, _ = call("GET", f"{rg}/providers/Microsoft.ContainerService/managedClusters/{NAME}?api-version=2024-05-01")
        print(st, b.get("properties", {}).get("provisioningState"), b.get("properties", {}).get("powerState"))
    elif cmd == "delete":
        print("delete", call("DELETE", f"{rg}?api-version=2021-04-01")[0])
    elif cmd == "k":
        code, logs = invoke(sys.argv[2], sys.argv[3:])
        print(logs)
        sys.exit(0 if code == 0 else 1)
    elif cmd == "bg":
        pod, script, args = sys.argv[2], sys.argv[3], " ".join(sys.argv[4:])
        base = os.path.basename(script)
        c = (f"kubectl cp {base} ch/{pod}:/tmp/{base} -c clickhouse && kubectl exec -n ch {pod} -c clickhouse -- "
             f"bash -c 'nohup bash /tmp/{base} {args} > /tmp/{base}.log 2>&1 < /dev/null & echo started {base}'")
        print(invoke(c, [script])[1])
    elif cmd == "arm":  # aks.py arm METHOD PATH [json-file]: a raw ARM call
        body = json.load(open(sys.argv[4])) if len(sys.argv) > 4 else None
        st, b, _ = call(sys.argv[2], sys.argv[3], body)
        print(st, json.dumps(b) if os.environ.get("AZ_FULL") else json.dumps(b)[:4000])
    elif cmd == "cat":
        print(invoke(f"kubectl exec -n ch {sys.argv[2]} -c clickhouse -- cat {sys.argv[3]}")[1])
    else:
        sys.exit(__doc__)


main()
