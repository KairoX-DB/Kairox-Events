# KairoX Events

An optional add-on for [KairoX Historian](https://github.com/KairoX-DB/KairoX)
that saves events, such as operator actions and system messages, and alarms.
You can search them, see which alarms are open, and how long each one lasted.

It keeps what connectors push. It never checks limits, raises alarms or
acknowledges them: that is the control system's job.

**Install it from KairoX** (1.2.0 or later): open **Events**, then **Add-on**, and
select **Install**. The [guide](https://kairox-db.github.io/KairoX/guides/events/)
shows each step, also for a server without internet.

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
| `KAIROX_EVENTS_DATA` | `/data` | Holds the log of new events |
| `KAIROX_EVENTS_SEARCH_MB` | `256` | Most memory for finding events that wait for Cassandra |
| `KAIROX_EVENTS_BUFFER_MB` | `2048` | Most disk space for that log. It holds the last 30 to 40 seconds of events, and more while Cassandra is down |

Encrypted connections to Cassandra are not supported yet.

## Build and test

```sh
cargo test                                  # without Cassandra
docker run -d --name cassandra -p 127.0.0.1:9042:9042 cassandra:5.0
KAIROX_EVENTS_TEST_CASSANDRA=127.0.0.1:9042 cargo test

# These kill Cassandra and the add-on while events are pushed, then look for
# every event. About two minutes each.
cargo build
scripts/kill-test.py target/debug/kairox-events cassandra
scripts/confirmed-loss-test.py target/debug/kairox-events cassandra
# two KairoX servers, one loses its disk; needs a built KairoX as well
scripts/lost-disk-test.py ../KairoX/target/debug/kairox target/debug/kairox-events cassandra
# move events and alarms to an empty KairoX with an export and an import
scripts/export-import-test.py ../KairoX/target/debug/kairox target/debug/kairox-events cassandra
# 130 events per second for an hour, with searches running
scripts/day-test.py target/release/kairox-events cassandra /tmp/day 1 last
```

The full 24 hours run on GitHub: **Actions**, **Full-day test**, also in a fork
of this repository. It takes a bit more than a day, in 5 parts.
[The results](https://kairox-db.github.io/KairoX/benchmarks/events-full-day/) are on the website.

## Releases

Publishing a GitHub Release with a tag such as `v0.1.0` builds the container
image for Intel/AMD and ARM servers, tests that it starts, and pushes it to
`ghcr.io/kairox-db/kairox-events`. The release also gets the image as files,
for servers without internet: `docker load -i <file>`.
