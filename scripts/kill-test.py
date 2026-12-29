#!/usr/bin/env python3
"""Kill Cassandra and the add-on while events are pushed, then check that
every event that was answered "saved" is there exactly once.

  scripts/kill-test.py <kairox-events binary> <cassandra container> [keyspace]

The Cassandra must be a throwaway one in Docker on port 9042 of this host.
"""
import http.client, json, os, signal, subprocess, sys, tempfile, threading, time

BIN, CASS = sys.argv[1], sys.argv[2]
KS = sys.argv[3] if len(sys.argv) > 3 else "kairox_events_kill"
RATE, SECONDS, BATCH = 130, 45, 13
TOKEN = os.urandom(24).hex()
STREAM = f"kill-{int(time.time())}"
data = tempfile.mkdtemp()


def cql(q):
    return subprocess.run(["docker", "exec", CASS, "cqlsh", "-e", q], check=True, capture_output=True, text=True).stdout


def call(method, path, body=None):
    c = http.client.HTTPConnection("127.0.0.1", 18094, timeout=30)
    c.request(method, path, json.dumps(body), {"Authorization": f"Bearer {TOKEN}"})
    r = c.getresponse()
    return r.status, json.loads(r.read() or b"null")


def start():
    env = dict(os.environ, KAIROX_EVENTS_TOKEN=TOKEN, KAIROX_EVENTS_LISTEN="127.0.0.1:18094",
               KAIROX_EVENTS_DATA=data, KAIROX_EVENTS_KEYSPACE=KS)
    p = subprocess.Popen([BIN], env=env, stdout=open(data + "/log", "a"), stderr=subprocess.STDOUT)
    for _ in range(100):
        try:
            if call("GET", "/status")[0] == 200:
                return p
        except OSError:
            time.sleep(0.1)
    sys.exit("the add-on does not start, see " + data + "/log")


cql(f"CREATE KEYSPACE IF NOT EXISTS {KS} WITH replication = {{'class':'NetworkTopologyStrategy','replication_factor':1}}")
proc = start()
saved, told, on_disk, retries, slowest = set(), {}, 0, 0, 0.0
t0 = time.time()
marks = []


def chaos():
    global proc
    time.sleep(10)
    marks.append(("Cassandra killed", time.time() - t0))
    subprocess.run(["docker", "kill", CASS], check=True, capture_output=True)
    time.sleep(8)
    marks.append(("add-on killed", time.time() - t0))
    proc.send_signal(signal.SIGKILL)
    proc.wait()
    proc = start()
    time.sleep(4)
    marks.append(("Cassandra started", time.time() - t0))
    subprocess.run(["docker", "start", CASS], check=True, capture_output=True)


th = threading.Thread(target=chaos)
th.start()
n = 0
while n < RATE * SECONDS:
    due = t0 + n / RATE
    time.sleep(max(0, due - time.time()))
    batch = [{"time": int(time.time() * 1e6), "id": f"e{i}", "source": f"P{i % 20}", "message": f"event {i}"}
             for i in range(n, n + BATCH)]
    while True:  # as a connector does: the same events again until they are saved
        t = time.time()
        try:
            code, answer = call("POST", "/events", {"stream": STREAM, "events": batch})
        except (OSError, http.client.HTTPException):
            code = 0
        slowest = max(slowest, time.time() - t)
        if code in (200, 202):
            on_disk += BATCH if code == 202 else 0
            saved.update(e["id"] for e in batch)
            told.update((e["id"], (code, round(time.time() - t0, 2))) for e in batch)
            break
        retries += 1
        time.sleep(0.2)
    n += BATCH
th.join()

# "waiting" is 0 once Cassandra has taken everything, "all_checked" once every
# event was seen in Cassandra after its commit log must be on disk.
for field, done, what in [("waiting", 0, "Cassandra has every event"), ("all_checked", True, "every event checked")]:
    for _ in range(120):
        code, s = call("GET", "/status")
        if s["cassandra"] and s[field] == done:
            break
        time.sleep(1)
    else:
        sys.exit(f"not finished: {s}, see {data}/log")
    marks.append((what, time.time() - t0))

for name, extra in [("by time", {}), ("by source", {"sources": [f"P{i}" for i in range(20)]})]:
    got, after = [], None
    while True:
        f = {"streams": [STREAM], "from": int((t0 - 60) * 1e6), **extra}
        code, p = call("POST", "/events/query", {"filter": f, "limit": 5000, "after": after})
        assert code == 200, p
        got += [e["id"] for e in p["events"]]
        after = p["next"]
        if after is None:
            break
    print(f"{name}: {len(got)} read, {len(saved - set(got))} missing, {len(got) - len(set(got))} double")
    ok = set(got) == saved and len(got) == len(saved)
    if not ok:
        for i in sorted(saved - set(got))[:20]:
            print(f"  missing {i}: answered {told[i][0]} at {told[i][1]} s")
        print("\n".join(f"  {at:5.1f} s  {what}" for what, at in marks))
        sys.exit("FAILED, see " + data + "/log")
proc.terminate()
print(f"{len(saved)} events saved, {on_disk} of them first on disk, {retries} retries, slowest answer {slowest:.1f} s")
for what, at in marks:
    print(f"  {at:5.1f} s  {what}")
print("PASSED")
