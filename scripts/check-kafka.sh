#!/usr/bin/env bash
set -euo pipefail

if [[ -z ${ICEPACK_KAFKA_BROKERS:-} ]]; then
    echo "SKIP: set ICEPACK_KAFKA_BROKERS to run the Kafka smoke test"
    exit 0
fi
: "${ICEPACK_KAFKA_CONTAINER:?set ICEPACK_KAFKA_CONTAINER to the Kafka Docker container ID}"

bin=${1:-target/debug/icepack}
tmp=$(mktemp -d "${TMPDIR:-/tmp}/icepack-kafka-XXXXXXXX")
trap 'rm -rf -- "$tmp"' EXIT
topic=${tmp##*/}
broker=(docker exec -i "$ICEPACK_KAFKA_CONTAINER")
timeout 30s "${broker[@]}" /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
    --create --topic "$topic" --partitions 1 --replication-factor 1
jq -c 'select(.offset == 0 or .offset == 4) | .event' examples/transactions.ndjson |
    timeout 30s "${broker[@]}" /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 \
        --topic "$topic" --sync

table=("$bin" --warehouse "$tmp/table")
consume=(kafka --brokers "$ICEPACK_KAFKA_BROKERS" --topic "$topic" --partition 0 --cluster smoke \
    --limit 1 --commit-every 1)

timeout 30s "${table[@]}" "${consume[@]}" > "$tmp/first.json"
jq -e '.received == 1 and .commits == 1 and .committed_offset == 0' "$tmp/first.json" > /dev/null
"${table[@]}" scan --shop 101 --rows |
    jq -es 'length == 1 and .[0].id == 1001 and .[0].status == "pending"' > /dev/null

timeout 30s "${table[@]}" "${consume[@]}" > "$tmp/restart.json"
jq -e '.received == 1 and .skipped_replay == 0 and .commits == 1 and .committed_offset == 1' \
    "$tmp/restart.json" > /dev/null
"${table[@]}" checkpoints | jq -e --arg topic "$topic" \
    '.["kafka:" + (["smoke", $topic, 0] | tojson)] == 1' > /dev/null
"${table[@]}" inspect --verify |
    jq -e '.verified_files > 0 and .table.snapshot.version == 2' > /dev/null
"${table[@]}" scan --shop 101 --rows |
    jq -es 'length == 1 and .[0].id == 1001 and .[0].status == "settled"' > /dev/null

jq -c '{received, skipped_replay, commits, committed_offset}' "$tmp/first.json" "$tmp/restart.json"
