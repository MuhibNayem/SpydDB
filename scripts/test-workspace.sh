#!/bin/sh
# Run the workspace's tests and say plainly which claims were not exercised.
#
# `cargo test` reports a suite whose tests skip as
#
#     test result: ok. 11 passed; 0 failed; ... finished in 0.00s
#
# which is the same line a suite that ran prints. That is the trap this script
# exists for: the MinIO and Kafka suites need a running stack, and without it
# they skip — so "1823 passed" on a machine without Docker proves 1780 of them
# and skips 43.
#
# Environment:
#   SONICDB_S3_ENDPOINT     e.g. http://127.0.0.1:9000
#   SONICDB_S3_BUCKET       e.g. lake
#   SONICDB_S3_ACCESS_KEY   e.g. sonicdb
#   SONICDB_S3_SECRET_KEY   e.g. sonicdb-secret
#   SONICDB_KAFKA_BOOTSTRAP e.g. 127.0.0.1:9092
#
# The stack is in tests/stack; tests/stack/README.md says how to start it.
set -eu

# Every suite that needs the network, with the variable it needs.
needs_minio='archive_minio ilm_archive_minio s3_minio lake_minio'
needs_kafka='kafka_real pipeline_kafka kafka_minio'

skipped=''
ran=0

if [ -n "${SONICDB_S3_ENDPOINT:-}" ]; then
    echo "object store: $SONICDB_S3_ENDPOINT (bucket ${SONICDB_S3_BUCKET:-?})"
    ran=$((ran + 1))
else
    for suite in $needs_minio; do
        skipped="$skipped $suite"
    done
fi

if [ -n "${SONICDB_KAFKA_BOOTSTRAP:-}" ]; then
    echo "broker:       $SONICDB_KAFKA_BOOTSTRAP"
    ran=$((ran + 1))
else
    for suite in $needs_kafka; do
        skipped="$skipped $suite"
    done
fi

cargo test --workspace --no-fail-fast -- --test-threads=8 "$@" 2>&1 | tee /tmp/sonicdb-test.log

if [ -n "$skipped" ]; then
    echo
    echo "=============================================================="
    echo "NOT EXERCISED BY THIS RUN"
    echo "=============================================================="
    echo
    echo "These suites skip without the stack, so the count above does not"
    echo "include their claims:"
    echo
    for suite in $skipped; do
        printf '  %-24s ' "$suite"
        case "$suite" in
            archive_minio)      echo "11  archives over a real bucket" ;;
            ilm_archive_minio)  echo " 4  the ILM archive stage over a bucket" ;;
            s3_minio)           echo " 8  the S3 client, SigV4 and ranged reads" ;;
            lake_minio)         echo " 6  Delta/Parquet in a bucket, through SQL" ;;
            kafka_real)         echo " 6  the Kafka wire protocol and record batches" ;;
            pipeline_kafka)     echo "14  pipelines over real topics" ;;
            kafka_minio)        echo " 2  a Kafka table and an Ingestor, through SQL" ;;
        esac
    done
    echo
    echo "The same claims without the network are covered by:"
    echo "  archive_memory     7  archives and the ILM stage, in memory"
    echo "  pipeline_memory    8  pipelines and all three error policies"
    echo "  pipeline_sources  10  file and HTTP sources, resumption"
    echo
    echo "To exercise the rest: docker compose -f tests/stack/docker-compose.yml up -d"
    echo "and export the variables named at the top of this script."
    echo "=============================================================="
fi

# A failure is a failure however the counts read.
grep -qE '^test result: FAILED' /tmp/sonicdb-test.log && exit 1
exit 0
