# KairoX Events

An optional add-on for [KairoX Historian](https://github.com/KairoX-DB/KairoX)
that saves events, such as operator actions and system messages, and lets you
search them.

It keeps what connectors push. It never checks limits, raises alarms or
acknowledges them: that is the control system's job.

> **Not ready to use yet.** The add-on itself works, but KairoX can't install
> it or pass requests on to it yet.

## How it fits in

```
connector ──► KairoX ──► KairoX Events ──► Cassandra
              checks who     checks, saves     the one KairoX
              is calling     and searches      already uses
```

- Connectors and dashboards use KairoX's address and their KairoX API key.
- The add-on listens on `127.0.0.1` only and answers only callers with the
  token it shares with KairoX.
- Its tables are in KairoX's own keyspace, so the number of copies and the
  database snapshots cover them too.

[docs/api.md](docs/api.md) describes the requests and
[docs/design.md](docs/design.md) how events are stored and what happens when
something fails.

## Settings

Environment variables. Those marked * can also be read from a file, with
`_FILE` added to the name.

| Variable | Default | |
|---|---|---|
| `KAIROX_EVENTS_TOKEN` * | | Required, at least 32 characters. Shared with KairoX |
| `KAIROX_EVENTS_LISTEN` | `127.0.0.1:8094` | |
| `KAIROX_EVENTS_CASSANDRA` | `127.0.0.1:9042` | One or more addresses, with commas |
| `KAIROX_EVENTS_KEYSPACE` | `kairox` | KairoX's data keyspace. KairoX creates it |
| `KAIROX_EVENTS_DATACENTER` | | Cassandra datacenter to prefer |
| `KAIROX_EVENTS_CASSANDRA_USER`, `KAIROX_EVENTS_CASSANDRA_PASSWORD` * | | |
| `KAIROX_EVENTS_DATA` | `/data` | Holds the disk buffer |
| `KAIROX_EVENTS_BUFFER_MB` | `2048` | Most disk space for events waiting for Cassandra |

Encrypted connections to Cassandra are not supported yet.

## Build and test

```sh
cargo test                                  # without Cassandra
docker run -d --name cassandra -p 127.0.0.1:9042:9042 cassandra:5.0
KAIROX_EVENTS_TEST_CASSANDRA=127.0.0.1:9042 cargo test

# Kills Cassandra and the add-on while events are pushed, about a minute.
cargo build && scripts/kill-test.py target/debug/kairox-events cassandra
```
