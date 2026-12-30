#!/usr/bin/env bash
# Edge Vectors send logs and metrics to one OpenObserve on k3s while both get killed and run out of
# disk. Usage: VECTOR_BIN=path OPENOBSERVE_BIN=path tests/k3s-smoke/run.sh   (needs docker, python3)
# With SMALL_SERVER=1, OPENOBSERVE_BIN is the small server of edge-server/, which has no SQL.
# With LANCE_DUMP_BIN=path, the logs go to a Lance table. That needs an OpenObserve with the lance feature.
set -euo pipefail
cd "$(dirname "$0")"

NODE=k3s-smoke
EDGES=5
LINES=600
work=$(mktemp -d)

cleanup() {
    docker rm -fv "$NODE" >/dev/null 2>&1 || true
    rm -rf "$work"
}

node() { docker exec "$NODE" "$@"; }

load_image() {
    install -D "$2" "$work/$1/$1"
    docker build -q -t "smoke/$1" --build-arg "APP=$1" -f Dockerfile "$work/$1" >/dev/null
    docker save "smoke/$1" | docker exec -i "$NODE" ctr images import - >/dev/null
}

start_node() {
    # The full-disk steps fill these two tmpfs mounts; everything else is on the node's volume.
    docker run -d --name "$NODE" --privileged --tmpfs /run --tmpfs /var/run \
        --tmpfs /smoke/openobserve:size=1g --tmpfs /smoke/edges/edge-0:size=700m \
        -p 127.0.0.1::30080 rancher/k3s:v1.33.6-k3s1 server --disable-helm-controller \
        --disable coredns,traefik,servicelb,metrics-server,local-storage >/dev/null
    timeout 90 bash -c "until docker exec $NODE kubectl get nodes 2>/dev/null | grep -qw Ready; do sleep 1; done"
    # Loaded from here so that the node needs no registry access.
    docker pull -q rancher/mirrored-pause:3.6 >/dev/null
    docker save rancher/mirrored-pause:3.6 | docker exec -i "$NODE" ctr images import - >/dev/null
    for ((e = 0; e < EDGES; e++)); do node mkdir -p "/smoke/input/edge-$e"; done
}

start_writers() {
    docker exec -d "$NODE" sh -c "i=0; while [ \$i -lt $LINES ]; do i=\$((i+1))
        for f in /smoke/input/*; do echo \$i >> \$f/lines.log; done; sleep 0.1; done"
}

fill_disk() { node sh -c "dd if=/dev/zero of=$1/filler bs=1M; dd if=/dev/zero of=$1/filler2 bs=512" >/dev/null 2>&1 || true; }
free_disk() { node rm -f "$1/filler" "$1/filler2"; }
kill_all() {
    echo "kill -9 $1"
    node sh -c "kill -9 \$(pidof $1)"
}

# The server owns its table, so this reads a copy.
dump_lance_logs() {
    rm -rf "$work/lance"
    # docker cp cannot see into a tmpfs mount
    node tar -C /smoke/openobserve -cf - lance | tar -C "$work" -xf -
    "$LANCE_DUMP_BIN" "$work/lance/default/smoke_log"
}

# Prints "stream complete_edges missing resent", or fails when OpenObserve cannot answer.
arrived() {
    local dump=
    if [ -n "${LANCE_DUMP_BIN:-}" ]; then
        dump=$work/logs.json
        dump_lance_logs >"$dump" || return
    fi
    python3 - "$(docker port "$NODE" 30080)" "$EDGES" "$LINES" "$dump" "${SMALL_SERVER:-}" <<'PY'
import base64, collections, json, sys, time, urllib.request
addr, edges, lines, dump = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), sys.argv[4]
small = sys.argv[5]
now = int(time.time() * 1e6)
auth = "Basic " + base64.b64encode(b"root@example.com:Complexpass#123").decode()
def fetch(path, body=None):
    headers = {"Authorization": auth, "Content-Type": "application/json"}
    data = json.dumps(body).encode() if body else None
    req = urllib.request.Request(f"http://{addr}/api/default/{path}", data, headers)
    return json.load(urllib.request.urlopen(req, timeout=10))

def query_small(kind, stream):
    if kind == "metrics":
        # a line that was sent twice is the same sample
        found = fetch(f"prometheus/api/v1/series?match[]={stream}")["data"]
    else:
        body = {"stream": stream, "start": now - 3600 * 10**6, "end": now, "size": 100000}
        found = fetch("_query", body)["hits"]
    seen = collections.defaultdict(list)
    for record in found:
        seen[record["edge"]].append(record["n"])
    return [{"total": len(ns), "lines": len(set(ns))} for ns in seen.values()]

def query(kind, stream):
    if small:
        return query_small(kind, stream)
    sql = f'select edge, count(*) as total, count(distinct n) as lines from "{stream}" group by edge'
    body = {"sql": sql, "start_time": now - 3600 * 10**6, "end_time": now, "from": 0, "size": 100}
    return fetch(f"_search?type={kind}", {"query": body})["hits"]

def read_dump():
    seen = collections.defaultdict(list)
    for line in open(dump):
        record = json.loads(line)
        seen[record["edge"]].append(record["n"])
    return [{"total": len(ns), "lines": len(set(ns))} for ns in seen.values()]

logs = read_dump() if dump else query("logs", "smoke_log")
for kind, hits in (("logs", logs), ("metrics", query("metrics", "smoke_metric"))):
    got = sum(h["lines"] for h in hits)
    complete = sum(h["lines"] == lines for h in hits)
    print(kind, complete, edges * lines - got, sum(h["total"] for h in hits) - got)
PY
}

trap cleanup EXIT
start_node
load_image openobserve "$OPENOBSERVE_BIN"
load_image vector "$VECTOR_BIN"
docker cp -q . "$NODE:/smoke/test"
node kubectl create configmap vector --from-file=/smoke/test/vector.yaml >/dev/null
node kubectl apply -f /smoke/test/k8s.yaml >/dev/null
if [ -n "${LANCE_DUMP_BIN:-}" ]; then
    node kubectl set env statefulset/openobserve ZO_LANCE_STREAM=default/smoke_log >/dev/null
fi
node kubectl rollout status statefulset/openobserve --timeout=90s
node kubectl rollout status statefulset/edge --timeout=60s

start_writers
sleep 10
kill_all openobserve
sleep 15
echo "fill the disks of OpenObserve and edge-0"
fill_disk /smoke/openobserve
fill_disk /smoke/edges/edge-0
sleep 10
kill_all openobserve
kill_all vector
free_disk /smoke/openobserve
free_disk /smoke/edges/edge-0
sleep 2
node kubectl rollout status statefulset/openobserve --timeout=60s
sleep 3
kill_all openobserve

for ((i = 0; i < 60; i++)); do
    sleep 3
    result=$(arrived 2>/dev/null) || continue
    if [ "$(awk -v e=$EDGES '$2 == e' <<<"$result" | wc -l)" = 2 ]; then break; fi
done
node kubectl get pods
echo "stream  complete_edges  missing  resent   ($EDGES edges, $LINES lines each)"
echo "${result:-OpenObserve did not answer}"
[ "$(awk -v e=$EDGES '$2 == e' <<<"$result" | wc -l)" = 2 ] && echo PASS || { echo FAIL; exit 1; }
