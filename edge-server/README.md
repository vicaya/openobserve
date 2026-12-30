# Small server for logs and metrics

A server for edge devices with little memory and disk space. It takes logs and Prometheus metrics
at the same addresses as OpenObserve, and answers a write only once it is on the disk. The data is
in [Lance](https://github.com/lance-format/lance) tables, which other Lance tools can read.

It has a [small web UI](../web-minimal), log search and PromQL. It has no SQL, traces, dashboards,
alerts, pipelines, clusters, object storage or users other than the one from the settings, and no
TLS: put it behind a proxy if others can reach the network.

## Build and run

```sh
edge-server/build.sh openobserve:edge-server # static program and Alpine image
docker run -p 5080:5080 -v data:/data -e ZO_ROOT_USER_EMAIL=root@example.com \
    -e ZO_ROOT_USER_PASSWORD=... openobserve:edge-server
```

## Settings

| Variable | Default | |
|---|---|---|
| `ZO_ROOT_USER_EMAIL`, `ZO_ROOT_USER_PASSWORD` | | the login, required |
| `ZO_HTTP_ADDR`, `ZO_HTTP_PORT` | `0.0.0.0`, `5080` | |
| `ZO_DATA_DIR` | `./data/`, in the image `/data` | |
| `ZO_EDGE_MAX_DISK_MB` | 80% of the free space at the start | the oldest records make room for new ones |
| `ZO_COMPACT_DATA_RETENTION_DAYS` | no limit | |
| `ZO_EDGE_MEMORY_MB` | 4 | records in memory before they go into a file; twice as many at most |
| `ZO_MAX_FILE_RETENTION_TIME` | 600 | seconds after which they go into a file in any case |
| `ZO_WAL_FSYNC_DELAY_MS` | 50 | how long a write waits for others, to share one fsync |

The default disk limit only ever grows, and is kept in the file `max_disk`. If something else fills
the disk, the server refuses writes with status 503 until there is space again, and deletes nothing.
Clients have to send refused writes again, as Vector does with a disk buffer and
`retry_strategy: { type: all }` for its `http` sink. A record can then arrive twice.

## API

All but the login and `/healthz` need basic auth, or the cookie of the login.

| Request | |
|---|---|
| `POST /api/{org}/{stream}/_json`, `_multi` | logs as a JSON array, or one object per line |
| `POST /api/{org}/prometheus/api/v1/write` | Prometheus remote write |
| `POST /api/{org}/_query` | log search |
| `GET /api/{org}/prometheus/api/v1/...` | `query`, `query_range`, `labels`, `label/{name}/values`, `series`, `metadata` |
| `GET /api/{org}/streams?type=logs`, `metrics` | names, fields and sizes |

A log search has times in microseconds, and the same [search text](../web-minimal#search) as the UI:

```json
{"stream": "app", "search": "timeout level=error", "start": 0, "end": 1800000000000000, "size": 100}
```

It returns the newest records as `hits`. With `"step": 60` or `"by": "level"` it returns `counts`
instead: a list of time, value and number of records.

## How it stores data

1. All writes go to one log in `wal/`. Writes that arrive together share an fsync.
2. Records are also in memory, until there are enough for a segment: a Lance file, and an index of
   its words from 1 MB on. The new version of the table is then written, and the log deleted.
3. Eight or more small segments become one.

After a crash the log fills the memory again. Each table knows the last log file it has saved, so
that nothing is added twice.

A log stream has a column for each of its first 200 fields, with the type of the first value. Other
fields and values are in the JSON column `_overflow`. The metrics of an organization are one table
with a row per series and stretch of time.

## Test

```sh
cd edge-server && cargo test
SMALL_SERVER=1 VECTOR_BIN=... OPENOBSERVE_BIN=... tests/k3s-smoke/run.sh
```
