FROM apache/kafka-native:3.9.2

USER root
COPY start-kafka.sh /usr/local/bin/start-kafka.sh
RUN chmod +x /usr/local/bin/start-kafka.sh

ENTRYPOINT ["/usr/local/bin/start-kafka.sh"]
