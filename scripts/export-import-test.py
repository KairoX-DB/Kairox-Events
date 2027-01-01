#!/usr/bin/env python3
"""Move events and alarms to an empty KairoX with an export and an import, and
compare them.

  scripts/export-import-test.py <kairox binary> <kairox-events binary> <cassandra container>

9,000 events and 2 alarm steps are exported to a file. An empty KairoX imports
it: a dry run first, which must save nothing, then for real, then once more,
which must add nothing. The Cassandra must be a throwaway one in Docker on
port 9042 of this host.
"""
import http.client, json, os, re, secrets, subprocess, sys, tempfile, time
from base64 import b64encode

KAIROX, EVENTS, CASS = sys.argv[1:4]
EVENTS_N, STREAM = 9000, "move"
NOW = int(time.time() * 1e6)
RUN = int(time.time())
work = tempfile.mkdtemp()
procs, auth = [], {}


def cql(q):
    subprocess.run(["docker", "exec", CASS, "cqlsh", "-e", q], check=True, capture_output=True)


def raw(method, path, body=None):
    c = http.client.HTTPConnection("127.0.0.1", 18081, timeout=60)
    c.request(method, "/api/v1" + path, body, {"Content-Type": "application/json", **auth})
    r = c.getresponse()
    return r.status, r.read()


def ask(method, path, body=None):
    code, text = raw(method, path, None if body is None else json.dumps(body))
    if code not in (200, 202, 204):
        sys.exit(f"FAILED: {method} {path}: {code} {text.decode()[:300]}")
    return json.loads(text or b"null")


def wait(what, check):
    for _ in range(240):
        try:
            if check():
                return
        except OSError:
            pass
        time.sleep(0.5)
    sys.exit(f"FAILED: {what} did not happen, see {work}")


def start(name):
    """An empty KairoX with the add-on, both with tables of their own."""
    auth.clear()
    d, ks = f"{work}/{name}", f"kairox_move_{RUN}_{name}"
    cql(f"CREATE KEYSPACE {ks} WITH replication = {{'class':'NetworkTopologyStrategy','replication_factor':1}}")
    os.makedirs(d + "/kairox")
    os.makedirs(d + "/events")
    token = secrets.token_hex(24)
    with open(d + "/token", "w") as f:
        f.write(token)
    with open(d + "/kairox.toml", "w") as f:
        f.write(f"""[storage]
backend = "cassandra"
[storage.cassandra]
contact_points = ["127.0.0.1:9042"]
keyspace = "{ks}"
write_datacenter = "datacenter1"
security_keyspace = "{ks}_security"
""")
    base = {k: v for k, v in os.environ.items() if not k.startswith("KAIROX")}
    log = open(d + "/log", "a")
    procs.append(subprocess.Popen([KAIROX], stdout=log, stderr=log, env=dict(
        base, KAIROX_CONFIG=d + "/kairox.toml", KAIROX_LISTEN="127.0.0.1:18081", KAIROX_DATA_DIR=d + "/kairox",
        KAIROX_EVENTS_URL="http://127.0.0.1:18091", KAIROX_EVENTS_TOKEN_FILE=d + "/token")))
    procs.append(subprocess.Popen([EVENTS], stdout=log, stderr=log, env=dict(
        base, KAIROX_EVENTS_TOKEN=token, KAIROX_EVENTS_LISTEN="127.0.0.1:18091", KAIROX_EVENTS_DATA=d + "/events",
        KAIROX_EVENTS_KEYSPACE=ks)))
    wait("KairoX starts", lambda: raw("GET", "/version")[0] == 200)
    # Jobs are for administrators: make the first one with the code in the log.
    line = re.compile(r"(?i)setup[^\n]*?([A-Za-z0-9_-]{16,})")
    found = []

    def code():
        with open(d + "/log") as f:
            found[:] = line.findall(re.sub(r"\x1b\[[0-9;]*m", "", f.read()))
        return found
    wait("the setup code is in the log", code)
    password = secrets.token_urlsafe(16)
    ask("POST", "/auth/setup", {"token": found[0], "password": password})
    auth["Authorization"] = "Basic " + b64encode(f"admin:{password}".encode()).decode()
    wait("the add-on starts", lambda: (ask("GET", "/events/addon")["status"] or {}).get("cassandra"))


def stop():
    for p in procs:
        p.terminate()
        p.wait()
    procs.clear()


def job(j):
    while True:
        v = ask("GET", f"/jobs/{j['id']}")
        if v["status"] == "succeeded":
            return v
        if v["status"] in ("failed", "cancelled"):
            sys.exit(f"FAILED: {v}")
        time.sleep(0.3)


def everything():
    got, after = [], None
    while True:
        p = ask("POST", "/events/query", {"filter": {"streams": [STREAM], "from": NOW - 90_000_000_000},
                                          "limit": 5000, "after": after})
        got += p["events"]
        after = p["next"]
        if after is None:
            return got, ask("POST", "/alarms/active", {})["alarms"]


def check(what, ok):
    print(("ok      " if ok else "FAILED  ") + what, flush=True)
    if not ok:
        sys.exit(1)


try:
    start("first")
    ask("POST", "/events", {"stream": STREAM, "events": [
        {"time": NOW - i * 7_000_000, "id": f"e{i}", "source": f"P{i % 7}", "message": f'line one, "{i}"\nline two',
         "attributes": {"a": i}} for i in range(EVENTS_N)]})
    ask("POST", "/alarms", {"stream": STREAM, "alarms": [
        {"alarm": "A", "time": NOW - 5, "action": "raised", "severity": 7},
        {"alarm": "A", "time": NOW - 1, "action": "acknowledged", "user": "operator"}]})
    before = everything()
    check(f"the first KairoX has {len(before[0])} events and alarm steps, {len(before[1])} open alarm",
          len(before[0]) == EVENTS_N + 2 and len(before[1]) == 1)
    j = job(ask("POST", "/jobs", {"type": "export", "events": [STREAM], "start": NOW // 1000 - 90_000_000,
                                  "end": NOW // 1000 + 1000}))
    name = j["files"][0]["name"]
    data = raw("GET", f"/jobs/{j['id']}/files/{name}")[1]
    print(f"        exported to {name}, {len(data):,} bytes")
    stop()

    start("second")
    check("the second KairoX is empty", everything() == ([], []))
    for what, dry, want in [("a dry run saves nothing", "true", ([], [])),
                            ("after the import everything is the same", "false", before),
                            ("a second import adds nothing", "false", before)]:
        code, text = raw("POST", f"/jobs/import?dry_run={dry}&file_name={name}", data)
        if code not in (200, 202):
            sys.exit(f"FAILED: import: {code} {text.decode()[:300]}")
        job(json.loads(text))
        check(what, everything() == want)
    print("PASSED")
finally:
    stop()
