# Design

## A separate container

Many KairoX sites only need readings, so events are an add-on. KairoX checks
who is calling and which streams they may use, then passes the request on.
The add-on has no users, keys or access rules of its own.

## Tables

All in KairoX's keyspace:

| Table | Partition | Answers |
|---|---|---|
| `event_records` | stream and 10 minutes | what happened between 8 and 9? |
| `event_sources` | stream, source and day | what did TIC101 do last week? |
| `event_slots` | stream and 30 days | which 10 minutes hold anything? |
| `event_streams` | one | which streams are there, how long are they kept? |

- **Every event is stored twice**, in the first two tables. The index is
  written first, so an event is never saved where a search would miss it.
- **Partitions stay small.** At 130 events a second, 10 minutes hold 78,000
  events.
- **An event is one cell**, a JSON text. Filters run in the add-on, so any
  combination works without another table, and an event is never half of one
  version and half of another.
- **The first version stays.** An insert carries a write time that falls as
  the clock rises, so Cassandra ignores a later event with the same stream,
  time and id, without the cost of a read or a lightweight transaction.
  Between servers this is as exact as their clocks are. One gap: if a sender
  reuses an id and time for another *source*, the by-source table keeps both.

## Searching

A search reads in time order, opens up to 32 partitions ahead, and stops at
its page size or at `max_read`. It returns where it stopped. Searching for a
rare word over years is therefore many short requests.

## When something fails

| What fails | What happens |
|---|---|
| Cassandra | New events go to a log on this server's disk before the sender gets an answer, and to Cassandra when it returns. Searches answer 503 until then |
| The add-on | It goes on with the log when it starts again. Senders repeat what was not answered |
| The disk buffer is full | The sender gets 503 and has to keep the events |
| **This server's disk, while Cassandra is down** | **The events that were waiting on it are lost.** They have no second copy until Cassandra has them |

The last row is weaker than for readings, whose log KairoX copies to a second
server. It only matters while Cassandra can't save events: in normal running
the sender is answered after Cassandra has them. A 3-server cluster with 3
copies goes on saving when one server dies, so events don't wait there.

## Retention

Each server deletes old events every hour, one whole day at a time, the index
last. Two servers doing the same work is harmless. For as long as Cassandra
remembers a delete (10 days unless changed), events pushed for a deleted day
stay hidden, also when the retention was made longer in between.

## Not included

Writing over gRPC, reading from Kafka, and alarm records with a list of active
alarms (KairoX issue 90).
