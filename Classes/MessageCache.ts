import type { Envelope } from "./Topics";

/**
 * The last few minutes of every topic, kept to answer `since` reads without going back to Kafka.
 *
 * Entries are in arrival order, which is not `at` order: batches from different servers interleave and a
 * resent batch arrives late. So reads and pruning filter on `at` rather than slicing.
 */
const byTopic = new Map<string, Envelope[]>();
const eventIds = new Set<string>();

/** Every envelope with `at` at or after this is in the cache. */
let coveredSince = Date.now();

export namespace MessageCache
{
    export const init = (since: number) =>
    {
        coveredSince = since;
    };

    export const covers = (since: number) => since >= coveredSince;

    export const has = (eventId: string) => eventIds.has(eventId);

    /** False for an eventId already cached: a batch the sender resent after a lost response. */
    export const add = (envelope: Envelope): boolean =>
    {
        if (eventIds.has(envelope.eventId)) return false;
        eventIds.add(envelope.eventId);

        let list = byTopic.get(envelope.topic);
        if (!list) {
            list = [];
            byTopic.set(envelope.topic, list);
        }
        list.push(envelope);
        return true;
    };

    export const since = (topic: string, since: number, limit: number): Envelope[] =>
    {
        const result: Envelope[] = [];
        for (const e of byTopic.get(topic) ?? []) {
            if (e.at <= since) continue;
            result.push(e);
            if (result.length >= limit) break;
        }
        return result;
    };

    export const prune = (windowMs: number) =>
    {
        const cutoff = Date.now() - windowMs;
        for (const [topic, list] of byTopic) {
            const kept = list.filter(e => e.at >= cutoff);
            for (const e of list) if (e.at < cutoff) eventIds.delete(e.eventId);
            byTopic.set(topic, kept);
        }
        coveredSince = Math.max(coveredSince, cutoff);
    };
}
