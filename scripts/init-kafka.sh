#!/bin/sh
set -eu

topics=/opt/kafka/bin/kafka-topics.sh
broker=$KAFKA_BOOTSTRAP_SERVERS

[ "$KAFKA_PARTITIONS" = 3 ]
[ "$KAFKA_MEASUREMENTS_TOPIC" != "$KAFKA_REJECTS_TOPIC" ]

ensure_topic() {
    topic=$1
    partitions=$2
    "$topics" --bootstrap-server "$broker" --create --if-not-exists \
        --topic "$topic" --partitions "$partitions" --replication-factor 1
    description=$("$topics" --bootstrap-server "$broker" --describe --topic "$topic")
    printf '%s\n' "$description"
    if ! printf '%s\n' "$description" | grep -Eq "PartitionCount:[[:space:]]+$partitions[[:space:]]+ReplicationFactor:[[:space:]]+1([[:space:]]|$)"; then
        printf 'Configuration incompatible pour le topic %s\n' "$topic" >&2
        exit 1
    fi
}

ensure_topic "$KAFKA_MEASUREMENTS_TOPIC" "$KAFKA_PARTITIONS"
ensure_topic "$KAFKA_REJECTS_TOPIC" 1
