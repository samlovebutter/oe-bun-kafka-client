import { expect, test } from "bun:test";

// run with the client up (run.bat / run.sh), then
// bun test ./testing/tests.ts
const base = "http://localhost:1369";
const readToken = async (file: string) => (await Bun.file(`./Access Tokens/${file}`).text()).trim();
const gameToken = await readToken("GAME_TOKEN");
const botToken = await readToken("BOT_TOKEN");

const auth = (token: string) => ({ Authorization: `Bearer ${token}`, "Content-Type": "application/json" });
const server = { jobId: "test-job", placeVersion: 1 };
const joinLeave = (userId: number) => ({ eventId: crypto.randomUUID(), topic: "game.join_leave", at: Date.now(), server, data: { userId, joined: true } });
const post = (token: string, messages: unknown[]) => fetch(`${base}/messages`, { method: "POST", headers: auth(token), body: JSON.stringify({ messages }) });

test("health reports a connected Kafka", async () =>
{
    const health = await (await fetch(`${base}/health`)).json();
    expect(health.kafka).toBe(true);
});

test("a request without a token is refused", async () =>
{
    const res = await fetch(`${base}/messages`, { method: "POST", body: JSON.stringify({ messages: [] }), headers: { "Content-Type": "application/json" } });
    expect(res.status).toBe(401);
});

test("a valid message is accepted and a resent one is dropped", async () =>
{
    const message = joinLeave(1);
    const first = await (await post(gameToken, [message])).json();
    expect(first).toEqual({ status: "ok", accepted: 1, duplicates: 0, rejected: [] });

    // the consumer has to see it before the dedupe can
    await Bun.sleep(1500);
    const again = await (await post(gameToken, [message])).json();
    expect(again).toEqual({ status: "ok", accepted: 0, duplicates: 1, rejected: [] });
});

test("bad messages are rejected one by one, the rest still go through", async () =>
{
    const good = joinLeave(2);
    const badData = { ...joinLeave(3), data: { userId: "three", joined: true } };
    const noServer = { ...joinLeave(4), server: undefined };
    const notAllowed = { eventId: crypto.randomUUID(), topic: "bot.command", at: Date.now(), data: { name: "ping" } };
    const unknown = { ...joinLeave(5), topic: "game.nothing" };

    const result = await (await post(gameToken, [good, badData, noServer, notAllowed, unknown])).json();
    expect(result.accepted).toBe(1);
    expect(result.rejected.map((r: { eventId: string }) => r.eventId)).toEqual([badData.eventId, noServer.eventId, notAllowed.eventId, unknown.eventId]);
});

test("messages are read back by time", async () =>
{
    const since = Date.now() - 1;
    const message = joinLeave(6);
    await post(gameToken, [message]);
    await Bun.sleep(1500);

    const res = await fetch(`${base}/messages/game.join_leave?since=${since}`, { headers: auth(botToken) });
    const { messages } = await res.json();
    expect(messages.map((m: { eventId: string }) => m.eventId)).toContain(message.eventId);
});

test("since is exclusive", async () =>
{
    const message = joinLeave(8);
    await post(gameToken, [message]);
    await Bun.sleep(1500);

    const read = async (since: number) =>
        ((await (await fetch(`${base}/messages/game.join_leave?since=${since}`, { headers: auth(botToken) })).json()).messages as { eventId: string }[]).map(m => m.eventId);
    expect(await read(message.at)).not.toContain(message.eventId);
    expect(await read(message.at - 1)).toContain(message.eventId);
});

test("a command acknowledgement carries the server kind and roster", async () =>
{
    const ack = { eventId: crypto.randomUUID(), topic: "game.command_execution", at: Date.now(), server, data: { commandId: crypto.randomUUID(), outcome: "Nothing", kind: "public", roster: ["test-job", "other-job"] } };
    const noRoster = { ...ack, eventId: crypto.randomUUID(), data: { commandId: crypto.randomUUID(), outcome: "Success" } };

    const result = await (await post(gameToken, [ack, noRoster])).json();
    expect(result.accepted).toBe(1);
    expect(result.rejected.map((r: { eventId: string }) => r.eventId)).toEqual([noRoster.eventId]);
});

test("reading is limited by role", async () =>
{
    expect((await fetch(`${base}/messages/game.join_leave?since=0`, { headers: auth(gameToken) })).status).toBe(403);
    expect((await fetch(`${base}/messages/game.nothing?since=0`, { headers: auth(botToken) })).status).toBe(404);
    expect((await fetch(`${base}/messages/bot.command?since=0`, { headers: auth(gameToken) })).status).toBe(200);
});

test("new messages arrive over WebSocket", async () =>
{
    // Bun-only options object; the DOM typing knows only the protocols array
    const ws = new WebSocket(`ws://localhost:1369/ws`, { headers: { Authorization: `Bearer ${botToken}` } } as unknown as string[]);
    const received: string[] = [];
    const subscribed = new Promise<void>((resolve) => ws.addEventListener("message", (e) =>
    {
        const data = JSON.parse(String(e.data));
        if (data.subscribed) resolve();
        if (data.eventId) received.push(data.eventId);
    }));
    await new Promise(resolve => ws.addEventListener("open", resolve));
    ws.send(JSON.stringify({ subscribe: ["game.join_leave", "game.publish"] }));
    await subscribed;

    const message = joinLeave(7);
    await post(gameToken, [message]);
    await Bun.sleep(1500);
    ws.close();

    expect(received).toContain(message.eventId);
});
