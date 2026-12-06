#!/bin/bash

KAFKA_BIN=/opt/kafka/bin
BOOTSTRAP=localhost:9092

if ! $KAFKA_BIN/kafka-broker-api-versions.sh --bootstrap-server $BOOTSTRAP > /dev/null
then
    echo "Kafka broker is not running"
    exit 1
else
    echo "Kafka broker is running"
fi

# # --if-not-exists makes this a no-op once the topic is there.
# # retention.ms keeps the topic small: Kafka deletes old heartbeats itself, no consumer needed.
# if ! $KAFKA_BIN/kafka-topics.sh --bootstrap-server $BOOTSTRAP --create --if-not-exists \
#     --topic heartbeat --partitions 1 --replication-factor 1 --config retention.ms=60000 > /dev/null
# then
#     echo "Failed to create heartbeat topic"
#     exit 1
# fi

# if ! echo "ping $(date +%s)" | $KAFKA_BIN/kafka-console-producer.sh --bootstrap-server $BOOTSTRAP \
#     --topic heartbeat --command-property max.block.ms=5000
# then
#     echo "Failed to send message to heartbeat topic"
#     exit 1
# else
#     echo "Sent message to heartbeat topic"
# fi
