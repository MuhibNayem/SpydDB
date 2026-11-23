FROM apache/kafka:3.9.0
COPY server.properties /etc/kafka/sonicdb/server.properties
COPY entrypoint.sh /entrypoint.sh
ENTRYPOINT ["/entrypoint.sh"]
