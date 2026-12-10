import * as dns from "node:dns/promises";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import ConfluentKafka from "@confluentinc/kafka-javascript";
import * as sdk from "./savescum.ts";

const { Kafka, logLevel, ErrorCodes } = ConfluentKafka.KafkaJS;

const CODE_TO_TYPE = new Map<number, string>();
for (const [key, val] of Object.entries(ErrorCodes ?? {})) {
  if (typeof val === "number") {
    CODE_TO_TYPE.set(val, key);
  }
}

const KAFKA_SRV_NAME = process.env.KAFKA_SRV_NAME ?? "_kafka._tcp.kafka.default";
const KAFKA_PORT_SRV_NAME = process.env.KAFKA_PORT_SRV_NAME ?? "_9092._tcp.kafka.default";
const FALLBACK_BROKERS = (
  process.env.KAFKA_FALLBACK_BROKERS ?? "kafka1:9092,kafka2:9092,kafka3:9092"
)
  .split(",")
  .map((s) => s.trim())
  .filter(Boolean);

const TOPIC = "events";
const NUM_PARTITIONS = 3;
const CURSOR_GROUP = "durable-cursor";
const WORKER_COUNT = 2;

let brokers: string[] = [...FALLBACK_BROKERS];
let kafka!: InstanceType<typeof Kafka>;
let nextSeq = 1;
let totalAcked = 0;
let leaderSwitches = 0;

// Per-partition producer serialization & ground truth.
const inFlightPartition = new Set<number>();
const cursorInFlight = new Set<number>();
let adminInFlight = false;
const attemptedBySeq = new Map<number, { partition: number; payload: string }>();
const ackedByPartition = new Map<number, Map<number, { seq: number; payload: string }>>();
const maxAckedOffset = new Map<number, number>();
const maxObservedHigh = new Map<number, number>();
const lastLeaderByPartition = new Map<number, number>();
const committedCursorByPartition = new Map<number, number>();

// Consumer verification maps.
const verifiedRecords = new Map<number, Map<number, { seq: number; payload: string }>>();
const seqToOffsetByPartition = new Map<number, Map<number, number>>();

for (let p = 0; p < NUM_PARTITIONS; p++) {
  ackedByPartition.set(p, new Map());
  verifiedRecords.set(p, new Map());
  seqToOffsetByPartition.set(p, new Map());
  maxAckedOffset.set(p, -1);
  maxObservedHigh.set(p, 0);
  committedCursorByPartition.set(p, -1);
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

const TRANSIENT_RDKAFKA_TYPES = new Set([
  "ERR__TIMED_OUT",
  "ERR__MSG_TIMED_OUT",
  "ERR__TRANSPORT",
  "ERR__ALL_BROKERS_DOWN",
  "ERR__RESOLVE",
  "ERR__WAIT_COORD",
  "ERR__RETRY",
  "ERR__FAIL",
  "ERR__NOENT",
  "ERR__UNKNOWN_PARTITION",
  "ERR__UNKNOWN_TOPIC",
  "ERR__IN_PROGRESS",
  "ERR__INTR",
  "ERR__DESTROY",
  "ERR__STATE",
  "ERR__FATAL",
  "ERR__MAX_POLL_EXCEEDED",
  "ERR__REVOKE_PARTITIONS",
  "ERR__WAIT_CACHE",
  "ERR__QUEUE_FULL",
]);

const RESET_CLIENT_TYPES = new Set([
  "ERR__FATAL",
  "ERR__STATE",
  "ERR__DESTROY",
]);

function getErrorMeta(err: unknown): {
  name: string;
  message: string;
  code: number | null;
  type: string;
  retriable: boolean;
  fatal: boolean;
} {
  const rec = (err && typeof err === "object" ? err : {}) as Record<string, unknown>;
  const code = typeof rec.code === "number" ? rec.code : null;
  const rawType = typeof rec.type === "string" ? rec.type : "";
  const type = rawType || (code !== null ? (CODE_TO_TYPE.get(code) ?? "") : "");
  return {
    name: err instanceof Error ? err.name : "",
    message: err instanceof Error ? err.message : String(err),
    code,
    type,
    retriable: rec.retriable === true,
    fatal: rec.fatal === true,
  };
}

function isTransientKafkaError(err: unknown): boolean {
  const { name, message, code, type, retriable } = getErrorMeta(err);
  if (type === "ERR__INVALID_ARG" || type === "ERR__NOT_IMPLEMENTED" || type === "ERR__BAD_MSG") {
    return false;
  }
  if (retriable || TRANSIENT_RDKAFKA_TYPES.has(type) || (code !== null && code > 0)) {
    return true;
  }
  return (
    /KafkaJS(Connection|RequestTimeout|Timeout|NoBrokerAvailable|NumberOfRetriesExceeded|Protocol|GroupCoordinator|Rebalance|Coordinator|MetadataNotLoaded)/i.test(
      name
    ) ||
    /ECONNREFUSED|ECONNRESET|ETIMEDOUT|EPIPE|EHOSTUNREACH|ENETUNREACH|timeout|timed out|not enough|in-sync|leader|controller|coordinator|disconnected|closed|broken pipe|not available|network|rebalance|unknown topic|metadata not loaded|epoch|out of order|fenced|broker|all brokers are down|transport/i.test(
      message
    )
  );
}

function shouldResetClient(err: unknown): boolean {
  const { message, type, fatal } = getErrorMeta(err);
  return fatal || RESET_CLIENT_TYPES.has(type) || message === "kafka op timeout";
}

async function withTimeout<T>(
  promise: Promise<T>,
  timeoutMs = 3500
): Promise<
  | { ok: true; value: T }
  | { ok: false; transient: boolean; shouldReset: boolean; error: string }
> {
  let timer: ReturnType<typeof setTimeout> | null = null;
  try {
    const value = await Promise.race([
      promise,
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error("kafka op timeout")), timeoutMs);
      }),
    ]);
    return { ok: true, value };
  } catch (err) {
    const { type, message } = getErrorMeta(err);
    return {
      ok: false,
      transient: isTransientKafkaError(err),
      shouldReset: shouldResetClient(err),
      error: type ? `${type}: ${message}` : message,
    };
  } finally {
    if (timer) clearTimeout(timer);
  }
}

async function verifyDnsSrv(): Promise<void> {
  const [svcSrvs, portSrvs] = await Promise.all([
    dns.resolveSrv(KAFKA_SRV_NAME),
    dns.resolveSrv(KAFKA_PORT_SRV_NAME),
  ]);
  const svcTargets = svcSrvs.map((r) => `${r.name.replace(/\.$/, "")}:${r.port}`).sort();
  const portTargets = portSrvs.map((r) => `${r.name.replace(/\.$/, "")}:${r.port}`).sort();

  sdk.always("kafka_dns_srv_discovered_all_brokers", svcTargets.length === 3, {
    query: KAFKA_SRV_NAME,
    targets: svcTargets,
  });
  sdk.always(
    "kafka_dns_srv_port_consistent",
    JSON.stringify(svcTargets) === JSON.stringify(portTargets),
    { svcTargets, portTargets }
  );
  if (svcTargets.length > 0) {
    brokers = svcTargets;
    sdk.reachable("kafka_dns_srv_ok");
  }
}

async function verifyRuntimeCapabilities(): Promise<void> {
  const readTrim = (p: string): string => {
    try {
      return fs.readFileSync(p, "utf8").trim();
    } catch {
      return "";
    }
  };
  const memMax = readTrim("/sys/fs/cgroup/memory.max");
  const cpuMax = readTrim("/sys/fs/cgroup/cpu.max");
  const cpuOnline = readTrim("/sys/devices/system/cpu/online");
  const maxMapCount = readTrim("/proc/sys/vm/max_map_count");
  const aioMaxNr = readTrim("/proc/sys/fs/aio-max-nr");

  sdk.always("kafka_cgroup_v2_memory_limit_visible", /^\d+$/.test(memMax) && Number(memMax) > 0, {
    memMax,
  });
  sdk.always("kafka_cgroup_v2_cpu_limit_visible", /^\d+\s+\d+$/.test(cpuMax), { cpuMax });
  sdk.always("kafka_sysfs_cpu_visible", cpuOnline.length > 0, { cpuOnline });
  sdk.always("kafka_vm_max_map_count_raised", Number(maxMapCount) >= 262144, { maxMapCount });
  sdk.always("kafka_fs_aio_max_nr_raised", Number(aioMaxNr) >= 1048576, { aioMaxNr });

  // Verify inotify (AEZ-1053).
  const tmpFile = path.join(os.tmpdir(), "kafka-inotify-probe.properties");
  fs.writeFileSync(tmpFile, "v=1\n");
  const inotifyFired = await new Promise<boolean>((resolve) => {
    let done = false;
    const finish = (ok: boolean) => {
      if (done) return;
      done = true;
      try {
        watcher.close();
      } catch {
        // ignore
      }
      resolve(ok);
    };
    const watcher = fs.watch(tmpFile, () => finish(true));
    watcher.on("error", () => finish(false));
    setTimeout(() => {
      try {
        fs.writeFileSync(tmpFile, "v=2\n");
      } catch {
        finish(false);
      }
    }, 20);
    setTimeout(() => finish(false), 1000);
  });
  sdk.always("kafka_inotify_watch_works", inotifyFired, { tmpFile });
}

type AdminClient = ReturnType<InstanceType<typeof Kafka>["admin"]>;
type ProducerClient = ReturnType<InstanceType<typeof Kafka>["producer"]>;
type RdKafkaConsumer = InstanceType<typeof ConfluentKafka.KafkaConsumer>;

let sharedAdmin: AdminClient | null = null;
// One idempotent producer per partition: librdkafka 2.16.0 triggers a producer-wide
// epoch bump (rdkafka_broker.c:4700 -> rdkafka_idempotence.c:553) when a message times
// out on one partition, which can cause an already-transmitted retry on another
// partition to be re-sent under the new epoch and duplicated.
const producersByPartition = new Map<number, ProducerClient>();
let sharedCursorConsumer: RdKafkaConsumer | null = null;

async function ensureAdmin(): Promise<AdminClient> {
  if (sharedAdmin) return sharedAdmin;
  const admin = kafka.admin({
    kafkaJS: {
      retry: { initialRetryTime: 100, retries: 2 },
    },
    "socket.timeout.ms": 2000,
  });
  await admin.connect();
  sharedAdmin = admin;
  return admin;
}

async function resetAdmin(): Promise<void> {
  const prev = sharedAdmin;
  sharedAdmin = null;
  if (prev) {
    try {
      await prev.disconnect();
    } catch {
      // ignore
    }
  }
}

async function ensureProducer(partition: number): Promise<ProducerClient> {
  const existing = producersByPartition.get(partition);
  if (existing) return existing;
  const producer = kafka.producer({
    kafkaJS: {
      idempotent: true,
      acks: -1,
      maxInFlightRequests: 1,
      timeout: 2000,
      retry: { initialRetryTime: 100, retries: 5 },
    },
    "message.timeout.ms": 2500,
    "socket.timeout.ms": 2000,
    "linger.ms": 0,
  });
  await producer.connect();
  producersByPartition.set(partition, producer);
  return producer;
}

async function resetProducer(partition: number): Promise<void> {
  const prev = producersByPartition.get(partition);
  producersByPartition.delete(partition);
  if (prev) {
    try {
      await prev.disconnect();
    } catch {
      // ignore
    }
  }
}

// Use RdKafka.KafkaConsumer directly for cursor commits & readbacks because:
// 1. KafkaJS.Consumer.commitOffsets() in @confluentinc/kafka-javascript@1.11.1 calls
//    commitAsync() (src/kafka-consumer.cc:296) despite promising sync semantics.
// 2. KafkaJS.Admin.fetchOffsets() in @confluentinc/kafka-javascript@1.11.1 segfaults
//    (src/common.cc:1337, NULL deref on partitionList->cnt) on group-level errors.
async function ensureCursorConsumer(): Promise<RdKafkaConsumer> {
  if (sharedCursorConsumer) return sharedCursorConsumer;
  const consumer = new ConfluentKafka.KafkaConsumer(
    {
      "bootstrap.servers": brokers.join(","),
      "client.id": "savescum-driver-cursor",
      "group.id": CURSOR_GROUP,
      "enable.auto.commit": false,
      "socket.timeout.ms": 2000,
      "socket.connection.setup.timeout.ms": 2000,
      "reconnect.backoff.ms": 50,
      "reconnect.backoff.max.ms": 500,
      "retry.backoff.max.ms": 500,
      log_level: 0,
    },
    {}
  );
  consumer.on("event.error", () => {
    // Handled per-operation.
  });
  await new Promise<void>((resolve, reject) => {
    consumer.connect({ timeout: 2500 }, (err) => {
      if (err) reject(err);
      else resolve();
    });
  });
  sharedCursorConsumer = consumer;
  return consumer;
}

async function resetCursorConsumer(): Promise<void> {
  const prev = sharedCursorConsumer;
  sharedCursorConsumer = null;
  if (prev) {
    await new Promise<void>((resolve) => {
      try {
        prev.disconnect(() => resolve());
      } catch {
        resolve();
      }
    });
  }
}

async function probeClusterBrokers(
  timeoutMs = 2500
): Promise<Array<{ id: number; host: string; port: number }>> {
  const client = ConfluentKafka.AdminClient.create({
    "bootstrap.servers": brokers.join(","),
    "client.id": "savescum-driver-probe",
    log_level: 0,
  });
  try {
    const metadata = await new Promise<{
      brokers?: Array<{ id: number; host: string; port: number }>;
    }>((resolve, reject) => {
      client.getMetadata({ timeout: timeoutMs }, (err, data) => {
        if (err) reject(err);
        else resolve(data);
      });
    });
    return metadata.brokers ?? [];
  } finally {
    try {
      client.disconnect();
    } catch {
      // ignore
    }
  }
}

function handleConsumedRecord(partition: number, offset: number, rawValue: string): void {
  let parsed: { seq: number; p: number; tag: string };
  try {
    parsed = JSON.parse(rawValue) as { seq: number; p: number; tag: string };
  } catch {
    sdk.always("kafka_record_valid_json", false, { partition, offset, rawValue });
    return;
  }

  const attempted = attemptedBySeq.get(parsed.seq);
  sdk.always(
    "kafka_no_corrupted_or_phantom_record",
    attempted !== undefined && attempted.payload === rawValue,
    {
      partition,
      offset,
      seq: parsed.seq,
    }
  );
  sdk.always("kafka_record_partition_match", parsed.p === partition, {
    partition,
    payloadPartition: parsed.p,
    offset,
  });

  const ackMap = ackedByPartition.get(partition)!;
  const acked = ackMap.get(offset);
  if (acked) {
    sdk.always("kafka_exact_offset_payload_match", acked.payload === rawValue, {
      partition,
      offset,
      expected: acked.payload,
      observed: rawValue,
    });
  }

  const verMap = verifiedRecords.get(partition)!;
  const prev = verMap.get(offset);
  if (prev) {
    sdk.always("kafka_immutable_committed_log", prev.payload === rawValue, {
      partition,
      offset,
      first: prev.payload,
      second: rawValue,
    });
  } else {
    verMap.set(offset, { seq: parsed.seq, payload: rawValue });
  }

  // With idempotent producer, a given seq must never appear at two distinct offsets.
  const seqMap = seqToOffsetByPartition.get(partition)!;
  const prevOffsetForSeq = seqMap.get(parsed.seq);
  if (prevOffsetForSeq !== undefined) {
    sdk.always("kafka_idempotent_no_duplicate_seq", prevOffsetForSeq === offset, {
      partition,
      seq: parsed.seq,
      firstOffset: prevOffsetForSeq,
      secondOffset: offset,
    });
  } else {
    seqMap.set(parsed.seq, offset);
  }

  // Verify no acknowledged offset strictly below `offset` was skipped.
  for (const [ackOff] of ackMap.entries()) {
    if (ackOff < offset) {
      sdk.always("kafka_no_skipped_acked_offset", verMap.has(ackOff), {
        partition,
        missingOffset: ackOff,
        observedLaterOffset: offset,
      });
    }
  }

  sdk.sometimes("kafka_committed_record_consumed", true);
}

async function startConsumerLoop(): Promise<void> {
  while (true) {
    const consumer = kafka.consumer({
      kafkaJS: {
        groupId: "audit-reader",
        fromBeginning: true,
        autoCommit: false,
        sessionTimeout: 6000,
        heartbeatInterval: 1000,
        rebalanceTimeout: 6000,
        retry: { initialRetryTime: 150, retries: 3 },
      },
      "socket.timeout.ms": 2500,
    });
    try {
      await consumer.connect();
      await consumer.subscribe({ topic: TOPIC });
      await consumer.run({
        eachMessage: async ({ partition, message }) => {
          if (!message.value) return;
          const off = Number(message.offset);
          if (!Number.isFinite(off)) return;
          handleConsumedRecord(partition, off, message.value.toString("utf8"));
        },
      });
      // librdkafka's internal polling loop stays alive and auto-recovers across broker faults.
      return;
    } catch {
      try {
        await consumer.disconnect();
      } catch {
        // ignore
      }
      await sleep(300);
    }
  }
}

async function setupCluster(): Promise<void> {
  await verifyDnsSrv();
  await verifyRuntimeCapabilities();

  kafka = new Kafka({
    kafkaJS: {
      clientId: "savescum-driver",
      brokers,
      connectionTimeout: 2000,
      requestTimeout: 2500,
      retry: { initialRetryTime: 100, retries: 2 },
      logLevel: logLevel.NOTHING,
    },
    "socket.connection.setup.timeout.ms": 2000,
    "retry.backoff.max.ms": 500,
    "reconnect.backoff.ms": 50,
    "reconnect.backoff.max.ms": 500,
    "topic.metadata.refresh.interval.ms": 5000,
  });

  // Wait until all 3 KRaft brokers are registered and cluster metadata is active.
  let clusterReady = false;
  for (let i = 0; i < 160; i++) {
    const res = await withTimeout(
      (async () => {
        const [brokerList, admin] = await Promise.all([
          probeClusterBrokers(2500),
          ensureAdmin(),
        ]);
        const clusterId = await admin.clusterId({ timeout: 2500 });
        return { brokerList, clusterId };
      })(),
      3500
    );
    if (res.ok && res.value.brokerList.length === 3 && res.value.clusterId) {
      clusterReady = true;
      sdk.always("kafka_kraft_3node_cluster_formed", true, {
        clusterId: res.value.clusterId,
        brokerCount: res.value.brokerList.length,
      });
      break;
    }
    await resetAdmin();
    await sleep(250);
  }
  if (!clusterReady) {
    throw new Error("Kafka 3-node KRaft cluster did not converge");
  }

  // Create replicated topic with min.insync.replicas=2.
  let topicCreated = false;
  for (let i = 0; i < 40; i++) {
    const res = await withTimeout(
      (async () => {
        const admin = await ensureAdmin();
        await admin.createTopics({
          timeout: 5000,
          topics: [
            {
              topic: TOPIC,
              numPartitions: NUM_PARTITIONS,
              replicationFactor: 3,
              configEntries: [
                { name: "min.insync.replicas", value: "2" },
                { name: "unclean.leader.election.enable", value: "false" },
              ],
            },
          ],
        });
        return true;
      })(),
      6000
    );
    if (res.ok) {
      topicCreated = true;
      break;
    }
    await resetAdmin();
    await sleep(250);
  }
  if (!topicCreated) {
    throw new Error("Kafka topic creation did not succeed");
  }

  // Wait until all 3 partitions have leader and ISR=3 (metadata propagation in KRaft may lag createTopics briefly).
  let topicReady = false;
  for (let i = 0; i < 80; i++) {
    const res = await withTimeout(
      (async () => {
        const admin = await ensureAdmin();
        return await admin.fetchTopicMetadata({ topics: [TOPIC], timeout: 2500 });
      })(),
      3500
    );
    if (res.ok) {
      const t = res.value.find((x) => x.name === TOPIC);
      if (
        t &&
        t.partitions.length === NUM_PARTITIONS &&
        t.partitions.every((p) => p.leader >= 1 && p.isr.length === 3)
      ) {
        for (const p of t.partitions) {
          lastLeaderByPartition.set(p.partitionId, p.leader);
        }
        topicReady = true;
        break;
      }
    } else if (res.shouldReset) {
      await resetAdmin();
    }
    await sleep(250);
  }
  sdk.always("kafka_topic_all_partitions_isr3", topicReady, {});
  if (!topicReady) {
    throw new Error("Kafka topic partitions did not reach ISR=3");
  }

  // Produce 1 seed record to each partition with acks=all so logs & indexes exist before faults.
  for (let p = 0; p < NUM_PARTITIONS; p++) {
    const seq = nextSeq++;
    const payload = JSON.stringify({ seq, p, tag: "seed" });
    attemptedBySeq.set(seq, { partition: p, payload });
    let off = -1;
    for (let attempt = 0; attempt < 20; attempt++) {
      const res = await withTimeout(
        (async () => {
          const producer = await ensureProducer(p);
          return await producer.send({
            topic: TOPIC,
            messages: [{ partition: p, key: `p-${p}`, value: payload }],
          });
        })(),
        6000
      );
      if (res.ok) {
        off = Number(res.value[0]?.baseOffset ?? -1);
        if (off >= 0) break;
      }
      if (!res.ok && res.shouldReset) {
        await resetProducer(p);
      }
      await sleep(250);
    }
    sdk.always("kafka_seed_produce_ok", off >= 0, { partition: p, off });
    ackedByPartition.get(p)!.set(off, { seq, payload });
    maxAckedOffset.set(p, off);
    totalAcked += 1;
  }

  sdk.reachable("kafka_kraft_setup_complete");
}

async function opProduce(): Promise<void> {
  const partition = sdk.drawInt(0, NUM_PARTITIONS - 1);
  if (inFlightPartition.has(partition)) return;
  inFlightPartition.add(partition);
  try {
    const seq = nextSeq++;
    const payload = JSON.stringify({ seq, p: partition, tag: `w-${seq}` });
    attemptedBySeq.set(seq, { partition, payload });
    const prevMax = maxAckedOffset.get(partition) ?? -1;

    sdk.op("kafka_produce", { partition, seq });
    const res = await withTimeout(
      (async () => {
        const prod = await ensureProducer(partition);
        return await prod.send({
          topic: TOPIC,
          messages: [{ partition, key: `k-${seq % 8}`, value: payload }],
        });
      })(),
      3500
    );

    if (!res.ok) {
      sdk.always("kafka_produce_no_unexpected_error", res.transient, {
        partition,
        seq,
        error: res.error,
      });
      if (res.shouldReset) {
        await resetProducer(partition);
      }
      return;
    }

    const baseOff = Number(res.value[0]?.baseOffset ?? -1);
    sdk.always("kafka_producer_valid_offset", baseOff >= 0, { partition, baseOff });
    sdk.always("kafka_producer_monotonic_offset", baseOff > prevMax, {
      partition,
      observed: baseOff,
      prevMax,
    });
    const ackMap = ackedByPartition.get(partition)!;
    sdk.always("kafka_producer_unique_offset", !ackMap.has(baseOff), {
      partition,
      baseOff,
    });
    ackMap.set(baseOff, { seq, payload });
    maxAckedOffset.set(partition, baseOff);
    totalAcked += 1;

    sdk.sometimes("kafka_acks_all_produce_succeeded", true);
    sdk.explore("kafka_acked_records", String(Math.min(totalAcked, 30)));
  } finally {
    inFlightPartition.delete(partition);
  }
}

async function opAuditOffsetsAndMetadata(): Promise<void> {
  if (adminInFlight) return;
  adminInFlight = true;
  try {
    sdk.op("kafka_audit");

    const metaRes = await withTimeout(
      (async () => {
        const admin = await ensureAdmin();
        return await admin.fetchTopicMetadata({ topics: [TOPIC], timeout: 2500 });
      })(),
      3500
    );

    if (!metaRes.ok) {
      sdk.always("kafka_audit_no_unexpected_error", metaRes.transient, {
        error: metaRes.error,
      });
      if (metaRes.shouldReset) {
        await resetAdmin();
      }
      return;
    }

    const topicMeta = metaRes.value.find((t) => t.name === TOPIC);
    sdk.always(
      "kafka_topic_partition_count_preserved",
      topicMeta !== undefined && topicMeta.partitions.length === NUM_PARTITIONS,
      { found: topicMeta?.partitions.length ?? 0 }
    );
    if (topicMeta) {
      for (const p of topicMeta.partitions) {
        sdk.always(
          "kafka_valid_partition_leader",
          p.replicas.length === 3 && (p.leader < 0 || p.replicas.includes(p.leader)),
          { partition: p.partitionId, leader: p.leader, replicas: p.replicas, isr: p.isr }
        );
        const prevLeader = lastLeaderByPartition.get(p.partitionId);
        if (p.leader >= 1 && prevLeader !== undefined && prevLeader !== p.leader) {
          leaderSwitches += 1;
          sdk.sometimes("kafka_partition_leader_switched", true);
          sdk.explore("kafka_leader_switches", String(Math.min(leaderSwitches, 8)));
        }
        if (p.leader >= 1) {
          lastLeaderByPartition.set(p.partitionId, p.leader);
        }
      }
    }

    // librdkafka's ListOffsets returns ERR__NOENT ("Local: No such entry") when
    // every partition currently has leader === -1 (e.g. sole ISR broker shutting
    // down under unclean.leader.election.enable=false).
    if (!topicMeta || !topicMeta.partitions.some((p) => p.leader >= 0)) {
      return;
    }

    // Snapshot ground-truth watermarks BEFORE issuing ListOffsets so concurrent produces don't race.
    const expectedMinHigh = new Map<number, number>();
    const minObservedBefore = new Map<number, number>();
    for (let p = 0; p < NUM_PARTITIONS; p++) {
      expectedMinHigh.set(p, (maxAckedOffset.get(p) ?? -1) + 1);
      minObservedBefore.set(p, maxObservedHigh.get(p) ?? 0);
    }

    const offRes = await withTimeout(
      (async () => {
        const admin = await ensureAdmin();
        return await admin.fetchTopicOffsets(TOPIC, { timeout: 2500 });
      })(),
      3500
    );

    if (!offRes.ok) {
      sdk.always("kafka_audit_no_unexpected_error", offRes.transient, {
        error: offRes.error,
      });
      if (offRes.shouldReset) {
        await resetAdmin();
      }
      return;
    }

    for (const o of offRes.value) {
      const high = Number(o.high);
      // librdkafka returns RD_KAFKA_OFFSET_INVALID (-1001) or -1 when a partition
      // temporarily has no available leader during a fault window.
      if (!Number.isFinite(high) || high < 0) continue;
      const minAckHigh = expectedMinHigh.get(o.partition) ?? 0;
      const minObsHigh = minObservedBefore.get(o.partition) ?? 0;

      sdk.always("kafka_no_lost_acks_hwm", high >= minAckHigh, {
        partition: o.partition,
        observedHigh: high,
        expectedMinHigh: minAckHigh,
      });
      sdk.always("kafka_hwm_monotonic", high >= minObsHigh, {
        partition: o.partition,
        observedHigh: high,
        minObservedBefore: minObsHigh,
      });
      if (high > (maxObservedHigh.get(o.partition) ?? 0)) {
        maxObservedHigh.set(o.partition, high);
      }
    }
    sdk.sometimes("kafka_audit_succeeded", true);
  } finally {
    adminInFlight = false;
  }
}

async function opDurableCursorOffset(): Promise<void> {
  const partition = sdk.drawInt(0, NUM_PARTITIONS - 1);
  if (cursorInFlight.has(partition) || adminInFlight) return;
  cursorInFlight.add(partition);
  adminInFlight = true;
  try {
    const targetOffset = (maxAckedOffset.get(partition) ?? -1) + 1;
    const prevCommitted = committedCursorByPartition.get(partition) ?? -1;
    if (targetOffset <= prevCommitted) return;

    sdk.op("kafka_commit_cursor", { partition, targetOffset });
    const setRes = await withTimeout(
      (async () => {
        const consumer = await ensureCursorConsumer();
        consumer.commitSync({ topic: TOPIC, partition, offset: targetOffset });
        return true;
      })(),
      3500
    );

    if (!setRes.ok) {
      sdk.always("kafka_cursor_commit_no_unexpected_error", setRes.transient, {
        partition,
        targetOffset,
        error: setRes.error,
      });
      if (setRes.shouldReset) {
        await resetCursorConsumer();
      }
      return;
    }

    if (targetOffset > (committedCursorByPartition.get(partition) ?? -1)) {
      committedCursorByPartition.set(partition, targetOffset);
    }
    sdk.sometimes("kafka_cursor_offset_committed", true);

    // Read committed offsets back from __consumer_offsets and assert no regression.
    const minExpected = committedCursorByPartition.get(partition) ?? -1;
    const fetchRes = await withTimeout(
      (async () => {
        const consumer = await ensureCursorConsumer();
        return await new Promise<Array<{ topic: string; partition: number; offset: number }>>(
          (resolve, reject) => {
            consumer.committed([{ topic: TOPIC, partition }], 2500, (err, offsets) => {
              if (err) reject(err);
              else resolve(offsets);
            });
          }
        );
      })(),
      3500
    );
    if (fetchRes.ok) {
      const partEntry = fetchRes.value.find(
        (p) => p.topic === TOPIC && p.partition === partition
      );
      if (partEntry && Number.isFinite(partEntry.offset) && partEntry.offset >= 0) {
        sdk.always("kafka_committed_offset_no_regression", partEntry.offset >= minExpected, {
          partition,
          observed: partEntry.offset,
          minExpected,
        });
      }
    } else if (fetchRes.shouldReset) {
      await resetCursorConsumer();
    }
  } finally {
    cursorInFlight.delete(partition);
    adminInFlight = false;
  }
}

async function workerLoop(workerId: number): Promise<void> {
  while (true) {
    const choice = sdk.drawWeighted<string>([
      [50, "produce"],
      [35, "audit"],
      [15, "cursor"],
    ]);
    try {
      switch (choice) {
        case "produce":
          await opProduce();
          break;
        case "audit":
          await opAuditOffsetsAndMetadata();
          break;
        case "cursor":
          await opDurableCursorOffset();
          break;
      }
    } catch (err) {
      sdk.always("kafka_worker_no_uncaught_error", false, {
        workerId,
        choice,
        error: err instanceof Error ? err.message : String(err),
      });
    }
    await sleep(sdk.drawInt(20, 70));
  }
}

async function main(): Promise<void> {
  await setupCluster();
  // Start background consumer after setup so it streams committed records continuously.
  void startConsumerLoop();
  sdk.setupComplete();
  await sdk.flush();
  await Promise.all(Array.from({ length: WORKER_COUNT }, (_, i) => workerLoop(i)));
}

main().catch((err) => {
  console.error("[kafka-driver] fatal:", err);
  process.exit(1);
});
