#!/bin/sh
set -eu

broker=kafka:9092
topic=orders.created.v1
bin=/opt/kafka/bin

"$bin/kafka-topics.sh" --bootstrap-server "$broker" \
    --create --if-not-exists --topic "$topic" --partitions 3 --replication-factor 1 \
    --config cleanup.policy=delete --config retention.ms=-1 --config retention.bytes=-1

description=$("$bin/kafka-topics.sh" --bootstrap-server "$broker" --describe --topic '^orders\.created\.v1$')
if ! printf '%s\n' "$description" | grep -Eq 'PartitionCount:[[:space:]]+3[[:space:]]+ReplicationFactor:[[:space:]]+1([[:space:]]|$)'; then
    echo "Unexpected partition count or replication factor for $topic." >&2
    exit 1
fi

configs=$("$bin/kafka-configs.sh" --bootstrap-server "$broker" \
    --entity-type topics --entity-name "$topic" --describe --all)
for expected in 'cleanup.policy=delete' 'retention.ms=-1' 'retention.bytes=-1'; do
    if ! printf '%s\n' "$configs" | awk -v expected="$expected" '$1 == expected { found = 1 } END { exit !found }'; then
        echo "Unexpected topic configuration for $topic. Expected $expected." >&2
        exit 1
    fi
done

broker_configs=$("$bin/kafka-configs.sh" --bootstrap-server "$broker" \
    --entity-type brokers --entity-name 1 --describe --all)
for expected in 'min.insync.replicas=1' 'auto.create.topics.enable=false' \
    'offsets.topic.replication.factor=1' 'offsets.retention.minutes=10080' \
    'offsets.retention.check.interval.ms=600000'; do
    if ! printf '%s\n' "$broker_configs" | awk -v expected="$expected" '$1 == expected { found = 1 } END { exit !found }'; then
        echo "Unexpected broker configuration. Expected $expected." >&2
        exit 1
    fi
done

printf '%s\n' 'Kafka broker and orders.created.v1 configuration verified.'
