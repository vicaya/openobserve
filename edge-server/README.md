# Small server for logs and metrics

A server for edge devices with little memory and disk space. It takes logs and Prometheus metrics
at the same addresses as OpenObserve, and answers a write only once it is on the disk. The data is
in [Lance](https://github.com/lance-format/lance) tables, which other Lance tools can read.

It has a [small web UI](../web-minimal), log search and PromQL. It has no SQL, traces, dashboards,
alerts, pipelines, clusters or users other than the one from the settings, and no
TLS: put it behind a proxy if others can reach the network.

## Build and run

```sh
edge-server/build.sh openobserve:edge-server # static program and Alpine image
docker run -p 5080:5080 -v data:/data -e ZO_ROOT_USER_EMAIL=root@example.com \
    -e ZO_ROOT_USER_PASSWORD=... openobserve:edge-server
```

`FEATURES=s3 edge-server/build.sh` makes an image that is 4 MB larger and can [keep all records on
S3](#s3). `ARCH=arm64 edge-server/build.sh` makes one for 64-bit Arm, such as a Raspberry Pi 3 or
later with a 64-bit system, also on another machine. The program uses AES and similar instructions
only if the CPU has them.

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
| `ZO_S3_URI` | | `s3://bucket/device`, see [below](#s3) |
| `ZO_WAL_FSYNC_DELAY_MS` | 50 | how long a write waits for others, to share one fsync |

The default disk limit only ever grows, and is kept in the file `max_disk`. If something else fills
the disk, the server refuses writes with status 503 until there is space again, and deletes nothing.
Clients have to send refused writes again, as Vector does with a disk buffer and
`retry_strategy: { type: all }` for its `http` sink. A record can then arrive twice.

## S3

With `ZO_S3_URI`, all segments also go to S3 soon after they are written, and the local disk keeps
the newest ones as a cache. Each device needs an address of its own. The tables there are complete
Lance tables, apart from the last minutes.

- Writes never wait for S3. If it is away, segments wait on the disk.
- At the disk limit, only segments that are on S3 lose their local copy. If that is not enough, the
  server refuses writes with status 503 until S3 is back. Nothing is deleted. The write-ahead log
  can exceed the limit by a few times `ZO_EDGE_MEMORY_MB`.
- Records on S3 are deleted only after `ZO_COMPACT_DATA_RETENTION_DAYS`. A lifecycle rule must not
  delete them, but should abort incomplete multipart uploads.
- A server with an empty data directory takes over the records at its address, and the previous
  server stops uploading. What was not uploaded yet stays on the old disk.
- A search first looks at the summary of each segment, which stays on the disk. Counts over time, by
  level or by another field with at most 16 values often need nothing else. Neither do words that
  are nowhere. All else reads only the parts of the files that can match.
- The first start needs S3. Later ones do not.
- Lists of metrics and labels without a time range cover only what is on the disk.

The bucket and keys come from the usual variables: `AWS_REGION`, `AWS_ENDPOINT_URL` for other
servers than AWS, and `AWS_ACCESS_KEY_ID` with `AWS_SECRET_ACCESS_KEY`. Without keys, these work:

| | |
|---|---|
| Web identity (STS) | `AWS_WEB_IDENTITY_TOKEN_FILE`, `AWS_ROLE_ARN`, maybe `AWS_ENDPOINT_URL_STS` (HTTPS) |
| EKS Pod Identity, ECS | the variables that these set |
| EC2, or a program that acts like it | maybe `AWS_METADATA_ENDPOINT` |

`SSL_CERT_FILE` names the certificates of a private authority. The server needs to read, write, list
and delete below its address.

With OpenBao or Vault as the issuer, its agent keeps the token file fresh. The agent reads the token
again every `static_secret_render_interval`, by default 5 minutes. For tokens of an hour, 30 minutes
are enough. [tests/edge-s3/run.sh](../tests/edge-s3/run.sh) has a complete example.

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
4. Each segment of logs has a summary in `meta/`: counts for each minute (or longer, if it covers
   more than a day), the time and number ranges of each 1024 records, and a Bloom filter of the
   words. It takes 1 to 2 % of the space of the segment.

After a crash the log fills the memory again. Each table knows the last log file it has saved, so
that nothing is added twice.

A log stream has a column for each of its first 200 fields, with the type of the first value. Other
fields and values are in the JSON column `_overflow`. The metrics of an organization are one table
with a row per series and stretch of time.

## Test

```sh
(cd edge-server && cargo test)
MINIO_BIN=... SERVER_BIN=... tests/edge-s3/run.sh # with OpenBao, and outages of both
SMALL_SERVER=1 VECTOR_BIN=... OPENOBSERVE_BIN=... tests/k3s-smoke/run.sh
```
