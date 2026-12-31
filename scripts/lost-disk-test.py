#!/usr/bin/env python3
"""Two KairoX servers, each with the add-on, on one Cassandra. While Cassandra
is away, events are pushed to the first server. Then that server and its disk
are gone for good, and Cassandra comes back. Every event that was answered
"saved" must be there exactly once.

  scripts/lost-disk-test.py <kairox binary> <kairox-events binary> <cassandra container> [kill]

Without "kill" Cassandra stops answering, as when the network fails. With
"kill" it crashes. A crashed Cassandra forgets the last moment of what it
confirmed. The first server would give that back, but its disk is gone too, so
with a single Cassandra, two failures at once, the last events before the
crash are lost. The test then only counts them, and fails for any other.

The Cassandra must be a throwaway one in Docker on port 9042 of this host. It
stands for the other Cassandra servers of a cluster: its own disk is kept.
"""
import http.client, json, os, shutil, signal, subprocess, sys, tempfile, time

KAIROX, EVENTS, CASS = sys.argv[1:4]
CRASH = sys.argv[4:] == ["kill"]
KS = f"kairox_disk_{int(time.time())}"
RATE, BATCH = 130, 13
STREAM = "lost-disk"
SECRET, TOKEN = os.urandom(24).hex(), os.urandom(24).hex()
work = tempfile.mkdtemp()


def cql(q):
    return subprocess.run(["docker", "exec", CASS, "cqlsh", "-e", q], check=True, capture_output=True, text=True).stdout


def call(node, method, path, body=None):
    c = http.client.HTTPConnection("127.0.0.1", 18080 + node, timeout=60)
    c.request(method, "/api/v1" + path, json.dumps(body), {"Content-Type": "application/json"})
    r = c.getresponse()
    text = r.read()
    try:
        return r.status, json.loads(text or b"null")
    except ValueError:
        return r.status, text.decode()


def wait(what, check, seconds=120):
    for _ in range(seconds * 2):
        try:
            if check():
                return
        except OSError:
            pass
        time.sleep(0.5)
    sys.exit(f"FAILED: {what} did not happen, see {work}")


def status(node):
    return call(node, "GET", "/events/addon")[1]["status"] or {}


def alive():
    c = http.client.HTTPConnection("127.0.0.1", 18081, timeout=10)
    c.request("GET", "/metrics")
    return "kairox_cluster_members_alive 2" in c.getresponse().read().decode()


procs = []


def start(n):
    d = f"{work}/server{n}"
    os.makedirs(d + "/kairox")
    os.makedirs(d + "/events")
    with open(d + "/token", "w") as f:
        f.write(TOKEN)
    with open(d + "/kairox.toml", "w") as f:
        f.write(f"""[storage]
backend = "cassandra"
[storage.cassandra]
contact_points = ["127.0.0.1:9042"]
keyspace = "{KS}"
write_datacenter = "datacenter1"
security_keyspace = "{KS}_security"
[cluster]
enabled = true
node_id = "server{n}"
secret = "{SECRET}"
rpc_listen = "127.0.0.1:{18190 + n}"
rpc_advertise = "127.0.0.1:{18190 + n}"
http_advertise = "127.0.0.1:{18080 + n}"
[cluster.discovery]
seeds = ["127.0.0.1:18191", "127.0.0.1:18192"]
""")
    base = {k: v for k, v in os.environ.items() if not k.startswith("KAIROX")}
    port = 18090 + n
    log = open(d + "/log", "a")
    procs.append(k := subprocess.Popen([KAIROX], stdout=log, stderr=log, env=dict(
        base, KAIROX_CONFIG=d + "/kairox.toml", KAIROX_LISTEN=f"127.0.0.1:{18080 + n}", KAIROX_DATA_DIR=d + "/kairox",
        KAIROX_EVENTS_URL=f"http://127.0.0.1:{port}", KAIROX_EVENTS_TOKEN_FILE=d + "/token")))
    wait(f"server {n} starts", lambda: call(n, "GET", "/version")[0] == 200)
    procs.append(e := subprocess.Popen([EVENTS], stdout=log, stderr=log, env=dict(
        base, KAIROX_EVENTS_TOKEN=TOKEN, KAIROX_EVENTS_LISTEN=f"127.0.0.1:{port}", KAIROX_EVENTS_DATA=d + "/events",
        KAIROX_EVENTS_KEYSPACE=KS)))
    wait(f"the add-on of server {n} starts", lambda: status(n).get("cassandra"))
    return [k, e]


saved, answers, confirmed = set(), {}, {}
slowest = 0.0


def push(seconds):
    global slowest
    t0, n = time.time(), 0
    while n < RATE * seconds:
        time.sleep(max(0, t0 + n / RATE - time.time()))
        first = len(saved)
        batch = [{"time": int(time.time() * 1e6), "id": f"e{first + i}", "source": f"P{i}", "message": "test"}
                 for i in range(BATCH)]
        t = time.time()
        code, a = call(1, "POST", "/events", {"stream": STREAM, "events": batch})
        slowest = max(slowest, time.time() - t)
        if code not in (200, 202):
            sys.exit(f"FAILED: {code} {a}")
        where = "saved in Cassandra" if code == 200 else "copy on " + str(a.get("copied_to") or f"none: {a.get('not_copied')}")
        answers[where] = answers.get(where, 0) + BATCH
        saved.update(e["id"] for e in batch)
        if code == 200:
            confirmed.update((e["id"], time.time()) for e in batch)
        n += BATCH


def find(partial=False):
    got, after = [], None
    while True:
        q = {"filter": {"streams": [STREAM]}, "limit": 5000, "after": after, "partial": partial}
        code, p = call(2, "POST", "/events/query", q)
        if code != 200:
            sys.exit(f"FAILED: {code} {p}")
        got += [e["id"] for e in p["events"]]
        after = p["next"]
        if after is None:
            return got


cql(f"CREATE KEYSPACE {KS} WITH replication = {{'class':'NetworkTopologyStrategy','replication_factor':1}}")
try:
    one, two = start(1), start(2)
    wait("the servers find each other", alive)
    push(10)
    print("Cassandra crashes" if CRASH else "Cassandra stops answering", flush=True)
    subprocess.run(["docker", "kill" if CRASH else "pause", CASS], check=True, capture_output=True)
    gone = time.time()
    away = len(saved)
    push(40)
    waiting = {f"e{i}" for i in range(away, len(saved))}
    seen = set(find(partial=True))
    print(f"{len(waiting)} events since then; the second server finds {len(waiting & seen)} of them without Cassandra")
    print("The first server is killed and its disk is deleted", flush=True)
    for p in one:
        p.send_signal(signal.SIGKILL)
        p.wait()
    shutil.rmtree(work + "/server1")
    subprocess.run(["docker", "start" if CRASH else "unpause", CASS], check=True, capture_output=True)

    def done():
        s = status(2)
        return s.get("cassandra") and s["waiting"] == 0
    wait("the second server saves its copies", done, 300)
    got = find()
    missing, double = saved - set(got), len(got) - len(set(got))
    for where, n in answers.items():
        print(f"  {n} events: {where}")
    print(f"{len(saved)} events were answered saved: {len(got)} read, {len(missing)} missing, {double} double")
    print(f"slowest answer {slowest:.1f} s")
    if CRASH:
        last = {i for i in missing if confirmed.get(i, 0) > gone - 2}
        print(f"  {len(last)} of the missing ones: confirmed by Cassandra in the 2 s before its crash")
        missing -= last
    if missing or double or answers.get("copy on server2", 0) < len(waiting) * 0.9:
        sys.exit(f"FAILED: {sorted(missing)[:20]}")
    print("PASSED")
finally:
    subprocess.run(["docker", "unpause", CASS], capture_output=True)
    for p in procs:
        if p.poll() is None:
            p.terminate()
