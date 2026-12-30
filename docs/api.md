# API

**Going through KairoX, as connectors and programs do?** Put `/api/v1` before
each address and send a KairoX API key:

```sh
curl -X POST http://localhost:8080/api/v1/events/query \
  -H "Authorization: Bearer $KAIROX_API_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"filter": {"streams": ["boiler01"],
        "from": "2026-12-29T08:00:00+05:30", "to": "2026-12-29T09:00:00+05:30"}}'
```

The rest of this page describes the add-on's own addresses, which only KairoX
calls. Every request but `/health` needs
`Authorization: Bearer <the shared token>`. Errors are
`{"errors": ["..."]}`.

## Save: `POST /events`

```json
{
  "stream": "boiler01",
  "events": [
    {
      "time": "2026-12-29T08:30:00.125001Z",
      "id": "dcs1:9f3a",
      "category": "action",
      "type": "SetpointChange",
      "source": "Area1.Unit2.TIC101",
      "severity": 300,
      "message": "Setpoint changed",
      "value": 412.5,
      "user": "asha",
      "station": "OS1",
      "attributes": {"old": 400}
    }
  ]
}
```

A plain list of events, each with its own `stream`, works too.

| Field | |
|---|---|
| `stream` | A named group of events, 1 to 100 letters, digits, `_`, `-`, `.`. Made by its first event |
| `time` | Required. ISO 8601 with a time zone, or a number of **microseconds** since 1970 |
| `id` | The source's event id. Without one, an id is made from the content |
| `severity` | 1 to 1000 |
| `value` | A number, a text or true/false |
| `attributes` | Any other names and values, at most 100 |

Everything but `stream` and `time` is optional. Unknown fields are refused,
so nothing is dropped silently. One request holds at most 10,000 events and
32 MB, and one event at most 64 KB.

| Answer | Meaning | What the sender does |
|---|---|---|
| 200 `{"saved": 1}` | Saved, and a search finds them | |
| 202 `{"saved": 1, "waiting": true}` | Saved on this server's disk, but Cassandra doesn't have them yet | |
| 400 | At least one event is wrong. **None** was saved | Fix it |
| 503 | Cassandra is down and the disk buffer is full | Send the same events again later |

Sending events again is always safe. **Stream, time and id** together
identify an event. It is stored once, and the first version stays.

## Search: `POST /events/query`

```json
{
  "filter": {
    "streams": ["boiler01"],
    "from": "2026-12-29T00:00:00Z",
    "to": "2026-12-30T00:00:00Z",
    "sources": ["Area1.Unit2.TIC101"],
    "severity_min": 200,
    "text": "setpoint"
  },
  "order": "newest_first",
  "limit": 100
}
```

- `streams` is required. `from` defaults to 24 hours before `to`, and `to` to
  an hour from now.
- Other filters: `categories`, `types`, `users`, `stations`, `severity_max`,
  and `attributes` with exact values. A list means "any of these", and
  different filters must all match.
- `text` finds words anywhere in the message, ignoring case.
- `limit` is at most 10,000. `order` can also be `oldest_first`.

The answer holds `events` and `next`. When `next` is not null there may be
more: send the same request with `"after": "<next>"`. A request reads at most
`max_read` events (200,000 unless the filter says otherwise, at most
1,000,000), so a page can hold fewer events than `limit`, or none, and still
have a `next`. `waiting` says how many events are on this server's disk and
can't be found yet.

## Count: `POST /events/count`

The same `filter`, with optional `every_seconds` for a count per time step
and `group_by`: `stream`, `source`, `category`, `type`, `severity`, `user` or
`station`. When `next` is not null, `total` and `buckets` cover only the part
read so far: ask again with `after` and add them up.

## Streams

`GET /events/streams` lists them. `PUT /events/streams/boiler01` with
`{"retention_days": 365}` keeps the events for 365 days, and `null` for ever,
which is the default. Older events are deleted within an hour, a whole day
(UTC) at a time.
