#!/usr/bin/env bash
# Start the broker from a configuration of our own.
#
# The image's entrypoint generates server.properties from KAFKA_* environment
# variables and always advertises a controller listener, which Kafka refuses to
# start with when a port is published. Running the broker directly from our own
# file avoids that rewrite, and keeps the configuration in the repository where
# it can be read.
set -euo pipefail
CONFIG=/etc/kafka/sonicdb/server.properties

if [ ! -f /var/lib/kafka/data/meta.properties ]; then
  /opt/kafka/bin/kafka-storage.sh format -t "${CLUSTER_ID}" -c "$CONFIG" --ignore-formatted
fi

exec /opt/kafka/bin/kafka-server-start.sh "$CONFIG"
