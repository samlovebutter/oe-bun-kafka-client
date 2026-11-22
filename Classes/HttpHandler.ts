import { Elysia, t } from "elysia";
import { envelopeSchema, Topics, type Envelope, type Role } from "./Topics";
import { MessageCache } from "./MessageCache";
import { KafkaHandler } from "./KafkaHandler";

export type ErrorType = "INCORRECT_TOKEN" | "FORBIDDEN" | "UNKNOWN_TOPIC" | "KAFKA_UNAVAILABLE";
type ErrorCode = { error: string, err_type: ErrorType };
type Rejection = { eventId: string, error: string };

const MAX_BATCH = 500;
const MAX_READ = 1000;

const bearer = (header: string | undefined) => header?.match(/^Bearer (.+)$/)?.[1];

export namespace HttpHandler
{
    export const init = (port: number, roleOf: (token: string | undefined) => Role | undefined) =>
    {
        const app = new Elysia();

        app.get("/health", async () => ({ status: "ok", kafka: await KafkaHandler.isReachable() }));

        // topic names, who may write and read them, and whether they need the sending server
        app.get("/topics", ({ headers, set }): ErrorCode | object =>
        {
            if (!roleOf(bearer(headers.authorization))) {
                set.status = 401;
                return { error: "Incorrect token", err_type: "INCORRECT_TOKEN" };
            }

            return [...Topics.all.values()].map(({ name, description, writers, readers, fromServer }) => ({ name, description, writers, readers, fromServer }));
        });

        // publish a batch; each message is checked on its own, so one bad message does not cost the rest
        app.post("/messages", async ({ headers, body, set }): Promise<ErrorCode | { status: string, accepted: number, duplicates: number, rejected: Rejection[] }> =>
        {
            const role = roleOf(bearer(headers.authorization));
            if (!role) {
                set.status = 401;
                return { error: "Incorrect token", err_type: "INCORRECT_TOKEN" };
            }

            const accepted: Envelope[] = [];
            const rejected: Rejection[] = [];
            const seen = new Set<string>();
            let duplicates = 0;
            for (const message of body.messages) {
                // already in Kafka: the sender resent a batch whose response it never got
                if (seen.has(message.eventId) || MessageCache.has(message.eventId)) {
                    duplicates++;
                    continue;
                }
                seen.add(message.eventId);

                const reason = Topics.rejectWrite(role, message);
                if (reason) rejected.push({ eventId: message.eventId, error: reason });
                else accepted.push(message);
            }

            try {
                await KafkaHandler.publish(accepted);
            } catch (err) {
                set.status = 503;
                return { error: `Kafka is unavailable: ${err}`, err_type: "KAFKA_UNAVAILABLE" };
            }

            return { status: "ok", accepted: accepted.length, duplicates, rejected };
        }, {
            body: t.Object({
                messages: t.Array(envelopeSchema, { maxItems: MAX_BATCH }),
            })
        });

        // messages of one topic whose `at` is after `since`, in the order Kafka received them. Exclusive, so a reader
        // passing the newest `at` it holds does not get that message again
        app.get("/messages/:topic", async ({ headers, params: { topic }, query, set }): Promise<ErrorCode | { messages: Envelope[] }> =>
        {
            const role = roleOf(bearer(headers.authorization));
            if (!role) {
                set.status = 401;
                return { error: "Incorrect token", err_type: "INCORRECT_TOKEN" };
            }
            if (!Topics.all.has(topic)) {
                set.status = 404;
                return { error: `Unknown topic ${topic}`, err_type: "UNKNOWN_TOPIC" };
            }
            if (!Topics.canRead(role, topic)) {
                set.status = 403;
                return { error: `Not allowed to read ${topic}`, err_type: "FORBIDDEN" };
            }

            const limit = Math.min(query.limit ?? MAX_READ, MAX_READ);
            if (MessageCache.covers(query.since)) return { messages: MessageCache.since(topic, query.since, limit) };

            try {
                return { messages: await KafkaHandler.read(topic, query.since, limit) };
            } catch (err) {
                set.status = 503;
                return { error: `Kafka is unavailable: ${err}`, err_type: "KAFKA_UNAVAILABLE" };
            }
        }, {
            query: t.Object({
                since: t.Number(),
                limit: t.Optional(t.Number({ minimum: 1 })),
            })
        });

        // live feed: send { subscribe: [topics] } after connecting, then every new message of those topics arrives
        app.ws("/ws", {
            beforeHandle: ({ headers, set }) =>
            {
                if (roleOf(bearer(headers.authorization))) return;
                set.status = 401;
                return "Incorrect token";
            },
            body: t.Object({
                subscribe: t.Array(t.String()),
            }),
            message: (ws, { subscribe }) =>
            {
                const role = roleOf(bearer(ws.data.headers.authorization));
                if (!role) return ws.close();

                const subscribed = subscribe.filter(name => Topics.canRead(role, name));
                for (const name of subscribed) ws.subscribe(name);
                ws.send({ subscribed, denied: subscribe.filter(name => !subscribed.includes(name)) });
            },
        });

        app.listen(port);
        console.log(`Listening on port ${port}`);

        KafkaHandler.onMessage(envelope => app.server?.publish(envelope.topic, JSON.stringify(envelope)));
        return app;
    };
}
