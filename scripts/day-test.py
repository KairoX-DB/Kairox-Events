#!/usr/bin/env python3
"""Push events at a steady rate for hours while searches run, then read every
event back. A long test can be done in parts: each part goes on with the data
and the numbers of the one before.

  scripts/day-test.py <kairox-events binary> <cassandra container> <state dir> <hours> [last]

"last" reads the events of all parts at the end, not only of this one. The
Cassandra must be a throwaway one in Docker on port 9042 of this host. The
result is <state dir>/part-<n>.json.
"""
import http.client, json, os, random, subprocess, sys, threading, time

BIN, CASS, STATE, HOURS = sys.argv[1], sys.argv[2], sys.argv[3], float(sys.argv[4])
LAST = sys.argv[5:] == ["last"]
RATE, BATCH, SOURCES = 130, 13, 200
KS, STREAM = "kairox_events_day", "plant"
PORT = 18094
TOKEN = os.urandom(24).hex()
os.makedirs(STATE + "/data", exist_ok=True)
try:
    with open(STATE + "/state.json") as f:
        state = json.load(f)
except FileNotFoundError:
    state = {"part": 0, "events": 0, "began": time.time()}
state["part"] += 1
part, first = state["part"], state["events"]


class Client:
    """One kept connection, as a sender or a dashboard has."""

    def __init__(self):
        self.c = http.client.HTTPConnection("127.0.0.1", PORT, timeout=60)

    def call(self, method, path, body=None):
        try:
            self.c.request(method, path, json.dumps(body), {"Authorization": f"Bearer {TOKEN}"})
            r = self.c.getresponse()
            return r.status, json.loads(r.read() or b"null")
        except (OSError, http.client.HTTPException):
            self.c.close()
            raise


def cql(q):
    subprocess.run(["docker", "exec", CASS, "cqlsh", "-e", q], check=True, capture_output=True)


cql(f"CREATE KEYSPACE IF NOT EXISTS {KS} WITH replication = {{'class':'NetworkTopologyStrategy','replication_factor':1}}")
log = open(f"{STATE}/part-{part}.log", "w")
addon = subprocess.Popen([BIN], stdout=log, stderr=log, env=dict(
    os.environ, KAIROX_EVENTS_TOKEN=TOKEN, KAIROX_EVENTS_LISTEN=f"127.0.0.1:{PORT}",
    KAIROX_EVENTS_DATA=STATE + "/data", KAIROX_EVENTS_KEYSPACE=KS))
main = Client()
for _ in range(300):
    try:
        if main.call("GET", "/status")[1]["cassandra"]:
            break
    except OSError:
        pass
    time.sleep(0.2)
else:
    sys.exit("the add-on does not start")

t0 = time.time()
stop = threading.Event()
save_ms, refused, waited = [], 0, 0
search_ms, search_errors = {}, []
newest_missed = 0
hourly = []


def micros(t):
    return int(t * 1e6)


def search():
    """One request a second: what a person at the Events page and a dashboard ask."""
    global newest_missed
    c, r, n = Client(), random.Random(part), 0
    while not stop.wait(1):
        now = time.time()
        one = {"streams": [STREAM], "sources": [f"Area{r.randrange(4)}.TIC{r.randrange(SOURCES // 4)}"]}
        kind, path, q = [
            ("the newest 100 events", "/events/query", {"filter": {"streams": [STREAM], "from": micros(now - 3600)}}),
            ("words in the messages of 10 minutes", "/events/query",
             {"filter": {"streams": [STREAM], "from": micros(now - 600), "text": f"to {r.randrange(400)}.5"}}),
            ("one source, 24 hours, counted per hour", "/events/count", {"filter": one, "every_seconds": 3600}),
            ("one hour, counted per category", "/events/count",
             {"filter": {"streams": [STREAM], "from": micros(now - 3600), "max_read": 1_000_000}, "group_by": "category"}),
        ][n % 4]
        n += 1
        known = state["events"]
        t = time.time()
        try:
            code, a = c.call("POST", path, q)
        except (OSError, http.client.HTTPException) as e:
            code, a = 0, repr(e)
        search_ms.setdefault(kind, []).append((time.time() - t) * 1000)
        if code != 200:
            search_errors.append([round(now - t0), kind, code, str(a)[:200]])
        elif kind.startswith("the newest") and known > first and int(a["events"][0]["id"][1:]) < known - 1:
            newest_missed += 1  # an event that was answered "saved" before the search


def percentiles(ms):
    s = sorted(ms) or [0]
    return {"count": len(ms), "median_ms": round(s[len(s) // 2], 1), "p99_ms": round(s[len(s) * 99 // 100], 1),
            "slowest_ms": round(s[-1], 1)}


def note():
    with open(f"/proc/{addon.pid}/status") as f:
        rss = next(int(l.split()[1]) for l in f if l.startswith("VmRSS"))
    hourly.append({"hour": round((time.time() - t0) / 3600, 2), "events": state["events"], "addon_mb": rss // 1024,
                   "last_hour_save": percentiles(save_ms[note.at:]), "waiting": main.call("GET", "/status")[1]["waiting"]})
    note.at = len(save_ms)
    print(json.dumps(hourly[-1]), flush=True)


note.at = 0
r = random.Random(first)
searcher = threading.Thread(target=search)
searcher.start()
sent, hours_noted = 0, 0
while sent < RATE * 3600 * HOURS:
    time.sleep(max(0, t0 + sent / RATE - time.time()))
    n, now = state["events"], time.time()
    batch = [{"time": micros(now) + i, "id": f"e{n + i}", "source": f"Area{(n + i) % 4}.TIC{(n + i) // 4 % (SOURCES // 4)}",
              "category": ["action", "system", "alarm"][(n + i) % 3], "type": "Setpoint", "severity": 1 + (n + i) % 1000,
              "message": f"Setpoint changed from {r.randrange(400)}.0 to {r.randrange(400)}.5", "user": f"operator{n % 9}",
              "attributes": {"old": r.randrange(400), "reason": "test"}} for i in range(BATCH)]
    while True:
        t = time.time()
        try:
            code, a = main.call("POST", "/events", {"stream": STREAM, "events": batch})
        except (OSError, http.client.HTTPException) as e:
            code, a = 0, repr(e)
        save_ms.append((time.time() - t) * 1000)
        if code in (200, 202):
            break
        refused += 1
        print("not saved:", code, a, flush=True)
        time.sleep(1)
    waited += BATCH if code == 202 else 0
    state["events"] += BATCH
    sent += BATCH
    if time.time() - t0 > (hours_noted + 1) * 3600:
        hours_noted += 1
        note()
lasted = time.time() - t0
stop.set()
searcher.join()
note()
for _ in range(300):
    if main.call("GET", "/status")[1]["all_checked"]:
        break
    time.sleep(1)
else:
    sys.exit("the add-on has not checked every event")

# Read them all, by time.
low = 0 if LAST else first
seen, double, unknown, after = bytearray(state["events"] - low), 0, 0, None
t = time.time()
since = state["began"] - 60 if LAST else t0 - 60
while True:
    q = {"filter": {"streams": [STREAM], "from": micros(since)}, "order": "oldest_first", "limit": 10000, "after": after}
    code, a = main.call("POST", "/events/query", q)
    if code != 200:
        sys.exit(f"reading back: {code} {a}")
    for e in a["events"]:
        i = int(e["id"][1:]) - low
        if not 0 <= i < len(seen):
            unknown += 1
        elif seen[i]:
            double += 1
        else:
            seen[i] = 1
    after = a["next"]
    if after is None:
        break
missing = seen.count(0)
size = subprocess.run(["docker", "exec", CASS, "sh", "-c", f"nodetool flush {KS}; du -sm /var/lib/cassandra/data/{KS}"],
                      capture_output=True, text=True).stdout.split()
result = {
    "part": part, "hours": round(lasted / 3600, 2), "events_sent": sent, "events_per_second": round(sent / lasted, 1),
    "all_events": state["events"], "saves": percentiles(save_ms), "answered_waiting": waited, "not_saved_and_repeated": refused,
    "searches": {k: percentiles(v) for k, v in search_ms.items()}, "failed_searches": len(search_errors),
    "first_failed_searches": search_errors[:20], "newest_search_missed_a_saved_event": newest_missed,
    "read_back": {"events": len(seen), "missing": missing, "double": double, "unknown": unknown,
                  "seconds": round(time.time() - t, 1)},
    "cassandra_mb": int(size[0]) if size else None, "hourly": hourly,
}
addon.terminate()
addon.wait()
with open(f"{STATE}/part-{part}.json", "w") as f:
    json.dump(result, f, indent=1)
with open(STATE + "/state.json", "w") as f:
    json.dump(state, f)
print(json.dumps(result, indent=1))
if missing or double or (unknown and LAST) or search_errors or newest_missed or sent / lasted < RATE * 0.99:
    sys.exit("FAILED")
print("PASSED")
