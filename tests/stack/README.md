# The connector test stack

MinIO and Kafka in Docker, for the tests that need a real service. A test that
needs one skips, saying so, when its environment variable is unset, so a
checkout without Docker still passes the whole suite.

    docker compose -f tests/stack/docker-compose.yml up -d
    docker compose -f tests/stack/docker-compose.yml exec kafka \
      /opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 \
      --create --topic events --partitions 2 --replication-factor 1

## The S3 tests

    export SONICDB_S3_ENDPOINT=http://127.0.0.1:9000
    export SONICDB_S3_BUCKET=lake
    export SONICDB_S3_ACCESS_KEY=sonicdb
    export SONICDB_S3_SECRET_KEY=sonicdb-secret
    cargo test -p sonic-connect --test s3_minio
    cargo test -p sonic-query   --test lake_minio

## The Kafka tests

    export SONICDB_KAFKA_BOOTSTRAP=127.0.0.1:9092
    cargo test -p sonic-connect --test kafka_real
    cargo test -p sonic-query   --test kafka_minio

Run the whole suite with both sets of variables and every test runs:

    cargo test --workspace

## Why the broker is built from a Dockerfile

`apache/kafka`'s entrypoint generates `server.properties` from `KAFKA_*`
variables, and its template always advertises a controller listener. Kafka
refuses to start when an advertised listener is a meta-address, so the image
cannot be started with a published port from environment variables alone.
`kafka/server.properties` advertises only the broker listener and
`kafka/entrypoint.sh` starts from it directly.
