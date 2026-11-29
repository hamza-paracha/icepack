#!/usr/bin/env bash
set -euo pipefail

bin=${1:-target/debug/icepack}
tmp=$(mktemp -d "${TMPDIR:-/tmp}/icepack-replay.XXXXXXXX")
trap 'rm -rf -- "$tmp"' EXIT

"$bin" generate --events 1024 --keys 96 --reorder-window 32 --drift-at 350 > "$tmp/events.ndjson"
table=("$bin" --warehouse "$tmp/table")
import=(run --input "$tmp/events.ndjson" --stream replay-demo --commit-every 256 --buckets 2)

"${table[@]}" "${import[@]}" > "$tmp/first.json"
jq -e '.received == 1024 and .commits == 4 and .committed_offset == 1023' "$tmp/first.json" > /dev/null
"${table[@]}" inspect --verify > "$tmp/before.json"
jq -e '.verified_files > 0 and .table.snapshot.version == 4' "$tmp/before.json" > /dev/null

# A fresh CLI process must use the durable cursor, not any in-memory state.
"${table[@]}" "${import[@]}" > "$tmp/replay.json"
jq -e '.received == 0 and .skipped_replay == 1024 and .commits == 0 and .committed_offset == 1023' "$tmp/replay.json" > /dev/null
"${table[@]}" inspect --verify > "$tmp/after.json"
diff -u "$tmp/before.json" "$tmp/after.json"

jq -c '{received, skipped_replay, commits, committed_offset}' "$tmp/first.json" "$tmp/replay.json"
