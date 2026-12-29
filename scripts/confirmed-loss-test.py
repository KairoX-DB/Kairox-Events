#!/usr/bin/env python3
"""Kill Cassandra again and again while many small batches are pushed, then
check that every event the add-on confirmed is there exactly once.

  scripts/confirmed-loss-test.py <kairox-events binary> <cassandra container> [kills]

Cassandra confirms a write shortly before its commit log is on disk, so each
kill takes some confirmed events with it. They must be back once the add-on
has checked everything.

The Cassandra must be a throwaway one in Docker on port 9042 of this host.
"""
import http.client, json, os, subprocess, sys, tempfile, threading, time

BIN, CASS = sys.argv[1], sys.argv[2]
KILLS = int(sys.argv[3]) if len(sys.argv) > 3 else 5
KS, PORT, TOKEN = "kairox_events_loss", 18095, os.urandom(24).hex()
data = tempfile.mkdtemp()


def docker(*a):
    subprocess.run(["docker", *a], check=True, capture_output=True)


def call(method, path, body=None):
    c = http.client.HTTPConnection("127.0.0.1", PORT, timeout=60)
    c.request(method, path, json.dumps(body), {"Authorization": f"Bearer {TOKEN}"})
    r = c.getresponse()
    return r.status, json.loads(r.read() or b"null")


def wait(what, ok, seconds=180):
    for _ in range(seconds * 5):
        try:
            if ok(call("GET", "/status")[1]):
                return
        except OSError:
            pass
        time.sleep(0.2)
    print("\n".join(l[:300] for l in open(data + "/log").read().splitlines() if "kairox_events" in l)[-4000:])
    sys.exit(f"timed out: {what}, status {call('GET', '/status')[1]}")


def read(stream, start, **extra):
    got, after = [], None
    while True:
        f = {"streams": [stream], "from": int((start - 60) * 1e6), **extra}
        code, p = call("POST", "/events/query", {"filter": f, "limit": 5000, "after": after})
        assert code == 200, p
        got += [e["id"] for e in p["events"]]
        after = p["next"]
        if after is None:
            return got


docker("exec", CASS, "cqlsh", "-e", f"CREATE KEYSPACE IF NOT EXISTS {KS} WITH replication = "
       "{'class':'NetworkTopologyStrategy','replication_factor':1}")
env = dict(os.environ, KAIROX_EVENTS_TOKEN=TOKEN, KAIROX_EVENTS_LISTEN=f"127.0.0.1:{PORT}",
           KAIROX_EVENTS_DATA=data, KAIROX_EVENTS_KEYSPACE=KS)
proc = subprocess.Popen([BIN], env=env, stdout=open(data + "/log", "a"), stderr=subprocess.STDOUT)
wait("start", lambda s: s["cassandra"])


def saves_directly():
    """The add-on has noticed that Cassandra is back: it answers 200 again."""
    for _ in range(300):
        event = {"time": int(time.time() * 1e6), "id": "x"}
        if call("POST", "/events", {"stream": "warm-up", "events": [event]})[0] == 200:
            return
        time.sleep(0.2)
    sys.exit(f"the add-on keeps answering 202, see {data}/log")


rounds = []
for k in range(KILLS):
    saves_directly()
    stream, start, told = f"loss-{time.time_ns()}", time.time(), {}
    dead = threading.Event()

    def kill():
        time.sleep(2.5 + k * 0.037)
        docker("kill", CASS)
        dead.set()

    th = threading.Thread(target=kill)
    th.start()
    # Stop with the kill: nothing pushed later tells the add-on about it.
    while not dead.is_set():
        batch = [{"time": int(time.time() * 1e6), "id": f"e{len(told) + i}", "source": "P"} for i in range(5)]
        code, _ = call("POST", "/events", {"stream": stream, "events": batch})
        assert code in (200, 202), code
        told.update((e["id"], code) for e in batch)
    th.join()
    docker("start", CASS)
    wait("Cassandra is back", lambda s: s["cassandra"])
    rounds.append((stream, start, told))
    print(f"kill {k + 1}: {len(told)} events confirmed, {sum(c == 202 for c in told.values())} of them as waiting", flush=True)

wait("every event checked", lambda s: s["waiting"] == 0 and s["all_checked"])
bad = 0
for k, (stream, start, told) in enumerate(rounds):
    for name, extra in [("time", {}), ("source", {"sources": ["P"]})]:
        got = read(stream, start, **extra)
        missing, double = set(told) - set(got), len(got) - len(set(got))
        bad += len(missing) + double
        print(f"kill {k + 1}, by {name}: {len(got)} of {len(told)} there, {len(missing)} missing, {double} double")
proc.terminate()
log = open(data + "/log").read()
print(f"Cassandra lost confirmed events and the check found them {log.count('Cassandra lost events it had confirmed')} times")
sys.exit("FAILED, see " + data + "/log") if bad else print("PASSED")
