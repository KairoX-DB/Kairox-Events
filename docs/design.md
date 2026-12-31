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
| `event_alarms` | stream and one of 16 parts | which alarms are open? |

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

## Alarms

- **A step of an alarm is an event**, with a second name beside its source, so
  the steps of one alarm are read from `event_sources` like those of a source.
- **The present state is one row per alarm**, a map with an entry per field.
  Each entry is written with the time of the step that set it as Cassandra's
  write time. So Cassandra itself keeps the newest, field by field, and steps
  may come late, twice, in any order and through any server. Nothing is read
  before it is written.
- **Same time:** the text of an entry starts with when it was received, and of
  two entries with the same write time Cassandra keeps the greater text.
- **A step more than a day in the future is refused.** It would win over every
  real change until then.
- The list of open alarms reads every alarm the stream ever had and filters.
  With 50,000 alarms that took about 0.6 seconds in a cloud container.
- The check before a step leaves the log (below) covers the present state too.
- Retention forgets closed alarms whose last change is older than the stream
  keeps. Open ones stay, however old.

## Searching

A search reads in time order, opens up to 32 partitions ahead, and stops at
its page size or at `max_read`. It returns where it stopped. Searching for a
rare word over years is therefore many short requests.

Events in the log that Cassandra does not have yet are held in memory too, up
to 256 MB (about half a million short events). Every read merges them with
what Cassandra has. An event leaves the memory only after Cassandra has it,
and the memory is asked first, so an event on its way is never missed.

## When is an event saved?

**Cassandra's "written" is not enough.** Unless it is set up otherwise,
Cassandra answers before its commit log is safely on disk. If it is killed,
the writes of the last fraction of a second are gone, although it confirmed
them. If the power fails, it can be the last 10 seconds.

So the add-on keeps its own copy until it is sure:

1. An event goes to a log on this server's disk (`fsync`), then to Cassandra.
   Only then does the sender get its answer.
2. At least 30 seconds later the add-on reads the event back from Cassandra:
   both copies and the index. By then Cassandra's commit log is on disk.
3. If it is there, it leaves the log. If not, it is written again.

When Cassandra was away, everything still in the log is written again at
once. Writing twice is harmless, because an event is stored once.

If Cassandra dies while no events arrive, the add-on finds out at step 2. For
up to about 35 seconds a search can then miss the newest events.

The 30 seconds assume Cassandra's own setting of `commitlog_sync_period`, 10
seconds. Don't raise it to more than 20.

## When something fails

| What fails | What happens |
|---|---|
| Cassandra | New events wait in the log and go to Cassandra when it returns, with those it may have lost. Searches find the waiting ones if the request allows a partial answer, and answer 503 otherwise |
| The add-on | It goes on with the log when it starts again. Senders repeat what was not answered |
| Power of the server | The same: the log is on disk |
| The log is full | The sender gets 503 and has to keep the events |
| **This server's disk, while Cassandra is down** | In a KairoX cluster another server has a copy and saves it. **On a single server the events that were waiting are lost** |

If that Cassandra did not only stop answering but crashed, and it was the only
one with the newest events, the copy does not cover the last moment before the
crash: Cassandra had confirmed those events, so nobody made a copy, and only
the first server's log still has them. They are lost if both fail at once.
With two or more copies in Cassandra, another Cassandra server has them.

## The copy on another server

When events have to wait, KairoX gives the same request to the add-on on
another server before it answers the sender. That add-on simply saves them, in
its own log and then in Cassandra. Nobody has to notice that the first server
died, and nothing has to be cleaned up when it did not: both save the same
events, and an event is stored once. For that the copy carries the time the
first server received the events, which decides which of two versions stays.

If no other server takes the copy within a few seconds, the sender is answered
anyway, and the answer says that there is no copy.

Events that Cassandra confirmed but may still lose (step 2 above) are not
copied. With two or more copies in Cassandra another node has them.

## Retention

Each server deletes old events every hour, one whole day at a time, the index
last. Two servers doing the same work is harmless. For as long as Cassandra
remembers a delete (10 days unless changed), events pushed for a deleted day
stay hidden, also when the retention was made longer in between.

## Not included

Reading from Kafka, and anything that acts on an alarm:
checking limits, raising, or acknowledging in the plant.
