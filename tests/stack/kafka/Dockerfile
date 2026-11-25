FROM apache/kafka:3.9.0
COPY server.properties /etc/kafka/spyddb/server.properties
COPY entrypoint.sh /entrypoint.sh
ENTRYPOINT ["/entrypoint.sh"]
