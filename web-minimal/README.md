# Minimal web UI

A small UI for edge clusters, written in Rust with [Leptos](https://leptos.dev): counts, simple
graphs, log search, and metrics with PromQL. It replaces the full UI from `web/` in the server.
It has no dashboards, alerts, traces, pipelines, user management or translations.

## Build

```sh
rustup target add wasm32-unknown-unknown
web-minimal/build.sh # names the wasm-bindgen version to install, if it is missing
cargo build --release --features minimal-ui
```

A debug build of the server reads `web-minimal/dist` from the disk, so that a changed UI needs no
new server.

`web-minimal/build.sh edge` builds it for the small server in [edge-server/](../edge-server), into
`dist-edge`.

## Search

| Term | Finds records |
|---|---|
| `timeout` | with this word in a full text field |
| `time*` | with a word that starts like this |
| `"slow request"` | with these words |
| `level=error` | with this value; also `!=`, and `<`, `<=`, `>`, `>=` for numbers |
| `path="/a b"` | with this value, which has a space |
| `-debug`, `-level=info` | without it |

A record has to match all terms. There is no `OR`.

## Test

```sh
cd web-minimal && cargo test
```
