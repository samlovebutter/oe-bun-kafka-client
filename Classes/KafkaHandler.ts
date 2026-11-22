import { Admin, Consumer, Producer, stringDeserializers, stringSerializers } from "@platformatic/kafka";
import type { Config } from "./ConfigHandler";
import { MessageCache } from "./MessageCache";
import { Topics, type Envelope } from "./Topics";

const RETRY_MS = 5_000;
const PRUNE_INTERVAL_MS = 60_000;
/** How long a read older than the cache may take before it answers with what it has. */
const READ_TIMEOUT_MS = 10_000;

let config: Config;
let admin: Admin | undefined;
let producer: Producer<string, string, string, string> | undefined;
const listeners: ((envelope: Envelope) => void)[] = [];

const brokers = () => ({ clientId: config.clientId, bootstrapBrokers: config.kafkaBrokers });
const topicNames = () => [...Topics.all.keys()];

/** Creates every topic Kafka does not have yet. Settings apply at creation only; an existing topic keeps its own. */
const ensureTopics = async (admin: Admin) =>
{
    const existing = new Set(await admin.listTopics());
    const missing = topicNames().filter(name => !existing.has(name));
    if (!missing.length) return;

    await admin.createTopics({
        topics: missing,
        partitions: 1,
        replicas: 1,
        configs: [
            // the record timestamp is the envelope's `at`, so reading by time means the time it happened
            { name: "message.timestamp.type", value: "CreateTime" },
            { name: "retention.ms", value: String(Math.round(config.retentionDays * 24 * 60 * 60 * 1000)) },
        ],
    });
    console.log("Created topics:", missing.join(", "));
};

/** Offsets of the first record at or after `timestamp` in every partition of `topics`; the end of a partition that has none. */
const offsetsAt = async (consumer: Consumer<string, string, string, string>, topics: string[], timestamp: number) =>
{
    const atTime = await consumer.listOffsets({ topics, timestamp: BigInt(timestamp) });
    const latest = await consumer.listOffsets({ topics });

    const offsets: { topic: string, partition: number, offset: bigint }[] = [];
    for (const topic of topics) {
        const ends = latest.get(topic) ?? [];
        (atTime.get(topic) ?? []).forEach((offset, partition) =>
        {
            // -1: no record that late, so start at the end
            offsets.push({ topic, partition, offset: offset < 0n ? ends[partition] ?? 0n : offset });
        });
    }
    return { offsets, latest };
};

const parse = (value: string): Envelope | undefined =>
{
    try {
        return JSON.parse(value) as Envelope;
    } catch (err) {
        console.warn("Skipping a record that is not JSON:", err);
        return undefined;
    }
};

/** Fills the cache from `cacheMinutes` ago onwards and hands every new message to the listeners. */
const consumeLive = async () =>
{
    const consumer = new Consumer({ ...brokers(), groupId: `${config.clientId}-live`, deserializers: stringDeserializers });
    const { offsets } = await offsetsAt(consumer, topicNames(), Date.now() - config.cacheMinutes * 60_000);
    MessageCache.init(Date.now() - config.cacheMinutes * 60_000);

    const stream = await consumer.consume({ topics: topicNames(), mode: "manual", offsets, autocommit: false });
    stream.on("data", message =>
    {
        const envelope = parse(message.value);
        if (!envelope || !MessageCache.add(envelope)) return;
        for (const listener of listeners) listener(envelope);
    });
    stream.on("error", err => console.error("Consumer stream error:", err));
};

const connect = async () =>
{
    while (true) {
        try {
            admin ??= new Admin(brokers());
            await ensureTopics(admin);
            await consumeLive();
            producer = new Producer({ ...brokers(), serializers: stringSerializers, idempotent: true });
            console.log("Kafka connected:", config.kafkaBrokers.join(", "));
            return;
        } catch (err) {
            console.warn(`Kafka is not reachable (${err instanceof Error ? err.message : err}), retrying in ${RETRY_MS / 1000}s`);
            await Bun.sleep(RETRY_MS);
        }
    }
};

export namespace KafkaHandler
{
    export const start = (cfg: Config) =>
    {
        config = cfg;
        void connect();
        setInterval(() => MessageCache.prune(config.cacheMinutes * 60_000), PRUNE_INTERVAL_MS);
    };

    export const onMessage = (listener: (envelope: Envelope) => void) =>
    {
        listeners.push(listener);
    };

    export const isReachable = async () =>
    {
        if (!admin || !producer) return false;
        try {
            await admin.metadata({ topics: [] });
            return true;
        } catch {
            return false;
        }
    };

    /** Throws when Kafka is not connected or refuses the batch; then nothing should be assumed published. */
    export const publish = async (envelopes: Envelope[]) =>
    {
        if (!envelopes.length) return;
        if (!producer) throw new Error("not connected yet");

        await producer.send({
            messages: envelopes.map(e => ({ topic: e.topic, key: e.eventId, value: JSON.stringify(e), timestamp: BigInt(Math.round(e.at)) })),
        });
    };

    /** Reads older than the cache: from the first record at `since` up to the end as it was when the read began. */
    export const read = async (topic: string, since: number, limit: number): Promise<Envelope[]> =>
    {
        const consumer = new Consumer({ ...brokers(), groupId: `${config.clientId}-read-${crypto.randomUUID()}`, deserializers: stringDeserializers });
        try {
            const { offsets, latest } = await offsetsAt(consumer, [topic], since);
            const remaining = new Map(offsets.filter(o => o.offset < (latest.get(topic)?.[o.partition] ?? 0n)).map(o => [o.partition, latest.get(topic)![o.partition]!]));
            if (!remaining.size) return [];

            const result: Envelope[] = [];
            const stream = await consumer.consume({ topics: [topic], mode: "manual", offsets, autocommit: false });
            const timeout = setTimeout(() => void stream.close(), READ_TIMEOUT_MS);
            try {
                for await (const message of stream) {
                    const envelope = parse(message.value);
                    if (envelope && envelope.at >= since) result.push(envelope);
                    if (result.length >= limit) break;

                    // the end is exclusive: the next offset to be written
                    if (message.offset + 1n >= (remaining.get(message.partition) ?? 0n)) remaining.delete(message.partition);
                    if (!remaining.size) break;
                }
            } finally {
                clearTimeout(timeout);
                await stream.close();
            }
            return result;
        } finally {
            await consumer.close();
        }
    };
}
