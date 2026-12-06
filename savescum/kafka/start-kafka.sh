#!/bin/sh
set -eu

NODE_ID="${KAFKA_NODE_ID:?KAFKA_NODE_ID is required}"
NODE_HOST="${KAFKA_NODE_HOST:?KAFKA_NODE_HOST is required}"
CLUSTER_ID="${CLUSTER_ID:-MkU3OEVBNTcwNTJENDM2Qk}"
LOG_DIR="/var/lib/kafka/data/logs"

mkdir -p "$LOG_DIR" /opt/kafka/config /opt/kafka/logs /mnt/shared/config

cat > /mnt/shared/config/server.properties <<EOF
process.roles=broker,controller
node.id=${NODE_ID}
controller.quorum.voters=1@kafka1:9093,2@kafka2:9093,3@kafka3:9093
listeners=PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093
advertised.listeners=PLAINTEXT://${NODE_HOST}:9092
inter.broker.listener.name=PLAINTEXT
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs=${LOG_DIR}
log.segment.bytes=2097152
log.index.size.max.bytes=131072
log.flush.interval.messages=1
log.retention.bytes=33554432
metadata.log.segment.bytes=8388608
metadata.log.max.record.bytes.between.snapshots=131072
offsets.topic.replication.factor=3
offsets.topic.num.partitions=3
transaction.state.log.replication.factor=3
transaction.state.log.min.isr=2
transaction.state.log.num.partitions=3
default.replication.factor=3
min.insync.replicas=2
unclean.leader.election.enable=false
auto.create.topics.enable=false
num.network.threads=2
num.io.threads=2
num.replica.fetchers=1
replica.lag.time.max.ms=3000
controller.quorum.election.timeout.ms=1000
controller.quorum.fetch.timeout.ms=1500
broker.session.timeout.ms=3000
broker.heartbeat.interval.ms=500
group.initial.rebalance.delay.ms=100
controlled.shutdown.enable=true
controlled.shutdown.max.retries=2
controlled.shutdown.retry.backoff.ms=300
EOF

cat > /mnt/shared/config/log4j.properties <<'EOF'
log4j.rootLogger=WARN, stdout
log4j.appender.stdout=org.apache.log4j.ConsoleAppender
log4j.appender.stdout.layout=org.apache.log4j.PatternLayout
log4j.appender.stdout.layout.ConversionPattern=[%d] %p %m (%c)%n
EOF

export CLUSTER_ID

result=$(/opt/kafka/kafka.Kafka setup \
  --default-configs-dir /etc/kafka/docker \
  --mounted-configs-dir /mnt/shared/config \
  --final-configs-dir /opt/kafka/config \
  -Dlog4j.configuration=file:/etc/kafka/docker/tools-log4j.properties 2>&1) || \
  echo "$result" | grep -qi "already formatted" || \
  { echo "$result"; exit 1; }

exec /opt/kafka/kafka.Kafka start \
  --config /opt/kafka/config/server.properties \
  -Dkafka.logs.dir=/opt/kafka/logs \
  -Dlog4j.configuration=file:/opt/kafka/config/log4j.properties \
  -Xmx192m
