#!/usr/bin/env bash
# Three daemons on localhost, talking HTTP. Walks through a partition, a
# UNIQUE conflict, a delete racing an update, reconnection and a restart, and
# checks that every node ends with the same state.
#
#   scripts/cluster.sh        run the demo and print what happens
#   scripts/cluster.sh --ci   same, quieter; exits non-zero on any mismatch
set -euo pipefail

cd "$(dirname "$0")/.."
CI=${1:-}
BASE_PORT=${BASE_PORT:-7101}
DATA=$(mktemp -d)
PIDS=()

cleanup() {
  for pid in "${PIDS[@]}"; do kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; done
  rm -rf "$DATA"
}
trap cleanup EXIT

say() { [[ "$CI" == "--ci" ]] || echo -e "\n\033[1m$*\033[0m"; }
url() { echo "http://127.0.0.1:$((BASE_PORT + $1))"; }
json() { python3 -c "import json,sys; d=json.load(sys.stdin); print($1)"; }

sql() { # node, statement
  local out
  out=$(curl -sS -X POST "$(url "$1")/sql" -H 'content-type: application/json' \
    -d "$(python3 -c 'import json,sys; print(json.dumps({"stmt": sys.argv[1]}))' "$2")")
  [[ "$CI" == "--ci" ]] || echo "  node $1> $2  →  $out"
  echo "$out" | json "d['ok']" | grep -q True || { echo "FAILED: $out"; exit 1; }
}

rows() { # node, select
  curl -sS -X POST "$(url "$1")/sql" -H 'content-type: application/json' \
    -d "$(python3 -c 'import json,sys; print(json.dumps({"stmt": sys.argv[1]}))' "$2")" | json "d['rows']"
}

hash() { curl -sS "$(url "$1")/status" | json "d['snapshot_hash']"; }

start() { # node
  local peers=()
  for j in 0 1 2; do [[ $j == "$1" ]] || peers+=("$(url $j)"); done
  PEER_ID="node$1" BIND_ADDR="127.0.0.1:$((BASE_PORT + $1))" DB_PATH="$DATA/node$1" \
    PEERS=$(IFS=,; echo "${peers[*]}") SYNC_INTERVAL_MS=200 RUST_LOG=error \
    target/release/crdtdb-daemon &
  PIDS[$1]=$!
  for _ in $(seq 50); do curl -s "$(url "$1")/status" >/dev/null && return; sleep 0.1; done
  echo "node $1 did not start"; exit 1
}

converged() { # wait until all three hashes match
  for _ in $(seq 50); do
    local h0 h1 h2
    h0=$(hash 0); h1=$(hash 1); h2=$(hash 2)
    if [[ "$h0" == "$h1" && "$h1" == "$h2" ]]; then echo "$h0"; return; fi
    sleep 0.1
  done
  echo "NOT CONVERGED: $(hash 0) $(hash 1) $(hash 2)"; exit 1
}

check() { # description, actual, expected
  if [[ "$2" != "$3" ]]; then echo "FAILED: $1: got $2, expected $3"; exit 1; fi
  [[ "$CI" == "--ci" ]] || echo "  ✓ $1"
}

cargo build --release --quiet --bin crdtdb-daemon
for i in 0 1 2; do start "$i"; done

say "Schema on node 0, replicated to everyone"
sql 0 "CREATE TABLE users (id TEXT PRIMARY KEY, email TEXT UNIQUE NOT NULL, name TEXT)"
sql 0 "INSERT INTO users VALUES ('u1', 'alice@x.com', 'Alice')"
converged >/dev/null

say "Partition: node 1 goes offline and keeps taking writes"
curl -sS -X POST "$(url 1)/admin/offline" >/dev/null
sql 1 "INSERT INTO users VALUES ('u2', 'bob@x.com', 'Bob from node 1')"
sql 0 "INSERT INTO users VALUES ('u3', 'bob@x.com', 'Bob from node 0')"
sql 1 "UPDATE users SET name = 'Alice (renamed on 1)' WHERE id = 'u1'"
sql 2 "DELETE FROM users WHERE id = 'u1'"

say "Heal the partition"
curl -sS -X POST "$(url 1)/admin/online" >/dev/null
H=$(converged)
check "all three nodes have the same hash" "$(hash 1)" "$H"
check "one bob@x.com is visible (u2 claimed it first)" \
  "$(rows 0 "SELECT id FROM users WHERE email = 'bob@x.com'" | tr -d ' ')" "[{'id':'u2'}]"
check "the loser is hidden, not deleted" "$(curl -sS "$(url 2)/conflicts" | json "len(d['hidden_rows'])")" "1"
check "u1's delete wins over the concurrent rename" "$(rows 2 "SELECT id FROM users WHERE id = 'u1'")" "[]"

say "Restart node 2 from its data directory"
kill "${PIDS[2]}"; wait "${PIDS[2]}" 2>/dev/null || true
start 2
check "node 2 comes back with the same state" "$(hash 2)" "$H"

say "Done: $(curl -sS "$(url 0)/status" | json "d['ops']") ops, hash $H"
