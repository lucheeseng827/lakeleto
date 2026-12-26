#!/usr/bin/env bash
# Run `lakeleto serve` behind MCPdef with lakeleto.toml, and check what an agent
# gets: its key opens the read tools, and nothing without one does; what the
# rules refuse never reaches Lakeleto; two agents' calls wait their turn; and
# the audit log holds every call under its agent, and verifies.
#
#   bash examples/mcpdef/check.sh <mcpdef> <lakeleto>
#
# <lakeleto> is a build with `serve`, `sql` and `mcp`, of this source. Needs
# python3.
set -euo pipefail

usage="usage: check.sh <mcpdef> <lakeleto>"
mcpdef=$(realpath "${1:?$usage}")
lakeleto=$(realpath "${2:?$usage}")
kit=$(cd "$(dirname "$0")" && pwd)
work=$(mktemp -d)
pids=()
cleanup() {
  for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
  wait 2>/dev/null || true
  rm -rf "$work"
}
trap cleanup EXIT
fail() {
  echo "::error title=Lakeleto behind MCPdef::$*"
  tail -n 20 "$work/mcpdef.log" 2>/dev/null || true
  exit 1
}

# What Lakeleto may read, and a file beside it that it may not.
mkdir "$work/data"
cp "$kit/../sample-data/orders.csv" "$kit/../sample-data/orders.parquet" "$work/data/"
echo "not,yours" >"$work/outside.csv"

secret() { python3 -c 'import secrets; print(secrets.token_hex(32))'; }
LAKELETO_TOKEN=$(secret) ALICE=mcpdef_key_$(secret) BOB=mcpdef_key_$(secret)
export LAKELETO_TOKEN ALICE BOB EXPECTED="$work/expected.json"
read -r lakeleto_port mcpdef_port < <(python3 -c '
import socket
held = [socket.create_server(("127.0.0.1", 0)) for _ in range(2)]
print(*(s.getsockname()[1] for s in held))')
export LAKELETO="http://127.0.0.1:$lakeleto_port/v1/mcp" MCPDEF="http://127.0.0.1:$mcpdef_port/mcp"

# The config as published is valid, and warns of nothing.
said=$("$mcpdef" validate --config "$kit/lakeleto.toml" 2>&1) || fail "lakeleto.toml is not valid: $said"
case $said in *⚠*) fail "lakeleto.toml: $said" ;; esac

# Then on free ports, with a key each for alice and bob in place of the one that
# opens nothing.
python3 - "$kit/lakeleto.toml" "$work/lakeleto.toml" "$lakeleto_port" "$mcpdef_port" <<'PY' || fail "lakeleto.toml is not as this check reads it"
import hashlib, os, re, sys
source, out, lakeleto, mcpdef = sys.argv[1:]
def key(name, secret):
    return (f'[[key]]\nname   = "{name}"\nsha256 = "{hashlib.sha256(secret.encode()).hexdigest()}"\n'
            'roles  = ["reader"]\n')
text, keys = re.subn(r'(?m)^\[\[key\]\]\nname .*\nsha256 .*\nroles .*\n',
                     key("alice", os.environ["ALICE"]) + "\n" + key("bob", os.environ["BOB"]), open(source).read())
text, listens = re.subn(r'(?m)^listen = "127\.0\.0\.1:7878"', f'listen = "127.0.0.1:{mcpdef}"', text)
text, urls = re.subn(r'(?m)^(url .*127\.0\.0\.1:)8080/', rf'\g<1>{lakeleto}/', text)
assert (keys, listens, urls) == (1, 1, 1), (keys, listens, urls)
open(out, "w").write(text)
PY

"$lakeleto" serve --root "$work/data" --addr "127.0.0.1:$lakeleto_port" >/dev/null 2>&1 &
pids+=($!)
for _ in $(seq 120); do
  curl -s -o /dev/null "http://127.0.0.1:$lakeleto_port/" && break
  sleep 0.25
done
(cd "$work" && exec "$mcpdef" run --http --config lakeleto.toml) >"$work/mcpdef.log" 2>&1 &
pids+=($!)

python3 - <<'PY' || fail "an answer was not what it should be"
import collections, concurrent.futures, itertools, json, os, sys, time, urllib.error, urllib.request

LAKELETO, MCPDEF = os.environ["LAKELETO"], os.environ["MCPDEF"]
ids = itertools.count(1)

def check(ok, what):
    if not ok:
        sys.exit(f"::error title=Lakeleto behind MCPdef::{what}")

def ask(url, bearer, method, params=None, id=None):
    headers = {"content-type": "application/json", "accept": "application/json, text/event-stream"}
    if bearer:
        headers["authorization"] = f"Bearer {bearer}"
    body = json.dumps({"jsonrpc": "2.0", "id": id or next(ids), "method": method, "params": params or {}})
    with urllib.request.urlopen(urllib.request.Request(url, body.encode(), headers), timeout=120) as response:
        return json.load(response)

def status(url, bearer):
    try:
        ask(url, bearer, "tools/list")
        return 200
    except urllib.error.HTTPError as e:
        return e.code

def call(agent, tool, **args):
    """(whether it was refused or failed, what it said)"""
    reply = ask(MCPDEF, os.environ[agent], "tools/call", {"name": f"lakeleto__{tool}", "arguments": args})
    check("result" in reply, f"{tool}: {reply}")
    return bool(reply["result"].get("isError")), reply["result"]["content"][0]["text"]

def answered(agent, tool, **args):
    failed, text = call(agent, tool, **args)
    check(not failed, f"{tool} {args} was not answered: {text}")
    return json.loads(text)

def refused(rule, tool, **args):
    failed, text = call("ALICE", tool, **args)
    check(failed and "MCPdef denied" in text and f"'{rule}'" in text,
          f"{tool} {args} was not refused under {rule}: {text}")

for _ in range(120):
    try:
        ask(MCPDEF, os.environ["ALICE"], "ping")
        break
    except urllib.error.HTTPError as e:
        sys.exit(f"alice's key: HTTP {e.code}")
    except OSError:
        time.sleep(0.25)
else:
    sys.exit("MCPdef did not answer")

# A key opens MCPdef, and only MCPdef; nothing opens it but a key.
check(status(MCPDEF, None) == 401, "MCPdef answered a request with no key")
check(status(MCPDEF, os.environ["LAKELETO_TOKEN"]) == 401, "MCPdef answered Lakeleto's token")
check(status(LAKELETO, os.environ["ALICE"]) == 401, "Lakeleto answered an agent's key")

# Every tool Lakeleto has under --root is one the config serves.
TOOLS = {"list", "describe", "preview", "profile", "query", "checksum"}
direct = {t["name"] for t in ask(LAKELETO, os.environ["LAKELETO_TOKEN"], "tools/list")["result"]["tools"]}
check(direct == TOOLS, f"Lakeleto's tools changed, so decide which the config serves: {sorted(direct ^ TOOLS)}")
served = {t["name"] for t in ask(MCPDEF, os.environ["ALICE"], "tools/list")["result"]["tools"]}
check(served == {f"lakeleto__{t}" for t in TOOLS}, f"tools/list: {sorted(served)}")

# Each of them answers.
rows = answered("ALICE", "query", path="orders.csv", sql="select count(*) from t")["rows"]
check(rows == [[5000]], f"query: {rows}")
answered("ALICE", "list")
answered("ALICE", "describe", path="orders.parquet")
answered("ALICE", "preview", path="orders.csv", rows=2)
answered("ALICE", "profile", path="orders.parquet", scan=100)
answered("ALICE", "checksum", path="orders.csv", against="orders.parquet")
allowed = 6

# What the rules refuse, in `path` for every tool, and in `against`.
outside = {"references": "s3://bucket/orders.csv", "absolute-paths": "/etc/hosts", "parent-paths": "../outside.csv"}
for kind, value in outside.items():
    for tool in sorted(TOOLS):
        refused(f"lakeleto-no-{kind}", tool, path=value, sql="select 1", against="orders.csv")
    refused(f"lakeleto-against-no-{kind}", "checksum", path="orders.csv", against=value)
denied = len(outside) * (len(TOOLS) + 1)

# The rules don't reach a query's `tables`. Lakeleto's --root does.
failed, text = call("ALICE", "query", sql="select * from x", tables=[{"name": "x", "path": "../outside.csv"}])
check(failed and "MCPdef" not in text and "yours" not in text, f"a query's `tables` left the root: {text}")
allowed += 1

# Lakeleto runs 8 calls at once. Eight from each of two agents wait their turn,
# and none is answered `busy`. The agents number their calls alike, as two
# clients do, and share a session: each still gets the answer to its own.
def slow(agent, n):
    who = f"{agent} {n}"
    sql = (f"select '{who}', count(*), sum(case when a.order_id <> b.order_id then 1 else 0 end) "
           "from t a cross join t b where a.order_id % 10 = 0")
    reply = ask(MCPDEF, os.environ[agent], "tools/call",
                {"name": "lakeleto__query", "arguments": {"path": "orders.csv", "sql": sql}}, id=1000 + n)
    text = reply["result"]["content"][0]["text"]
    if reply["result"].get("isError"):
        return text
    ours = reply["id"] == 1000 + n and json.loads(text)["rows"][0][0] == who
    return "answered" if ours else f"{who} got another call's answer: {reply['id']} {text}"
with concurrent.futures.ThreadPoolExecutor(16) as pool:
    answers = collections.Counter(pool.map(slow, ["ALICE", "BOB"] * 8, [n // 2 for n in range(16)]))
check(answers == {"answered": 16}, f"16 calls at once: {dict(answers)}")

with open(os.environ["EXPECTED"], "w") as f:
    json.dump({"key:alice allow": allowed + 8, "key:alice deny": denied, "key:bob allow": 8}, f)
PY

# Every tool call is in the audit log, under the agent whose key it came with;
# and neither Lakeleto's token nor a key is in what MCPdef wrote.
log="$work/mcpdef-audit/audit.log"
python3 - "$log" "$work/mcpdef.log" <<'PY' || fail "the audit log is not the calls that were made"
import collections, json, os, sys
records = [json.loads(line) for line in open(sys.argv[1]) if line.strip()]
calls = collections.Counter(f"{r['agent']} {r['decision']}" for r in records if r.get("method") == "tools/call")
assert calls == json.load(open(os.environ["EXPECTED"])), calls
for path in sys.argv[1:]:
    text = open(path).read()
    for name in ("LAKELETO_TOKEN", "ALICE", "BOB"):
        assert os.environ[name] not in text, f"{name} is in {path}"
PY
"$mcpdef" audit verify --path "$log" >/dev/null || fail "the audit log does not verify"

echo "Lakeleto behind MCPdef: ok"
