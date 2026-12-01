import { t } from "elysia";
import type { TSchema } from "@sinclair/typebox";
import { TypeCompiler, type TypeCheck } from "@sinclair/typebox/compiler";

/** Who is calling, decided by which token they present. */
export type Role = "game" | "publish" | "bot";

type TopicDefinition = {
    /** Kafka topic names allow only [a-zA-Z0-9._-], so the "game/donation" naming becomes "game.donation". */
    name: string,
    description: string,
    writers: Role[],
    readers: Role[],
    /** Sent by a game server, so the envelope must say which one. */
    fromServer: boolean,
    data: TSchema,
};

const UserId = t.Integer({ minimum: 1 });
/** Where a moderation action came from: the in-game admin panel, the anticheat, or a Discord command. */
const ActionSource = t.Union([t.Literal("admin"), t.Literal("anticheat"), t.Literal("bot")]);
const Text = (maxLength: number) => t.String({ maxLength });

const definitions: TopicDefinition[] = [
    {
        name: "game.donation", description: "transactions that happened in the game",
        writers: ["game"], readers: ["bot"], fromServer: true,
        data: t.Object({ userId: UserId, productId: t.Integer(), robux: t.Integer({ minimum: 0 }), purchaseId: Text(64) }),
    },
    {
        name: "game.command_execution", description: "the outcome of a bot.command on one server",
        writers: ["game"], readers: ["bot"], fromServer: true,
        data: t.Object({
            commandId: Text(64),
            outcome: t.Union([t.Literal("Success"), t.Literal("Refused"), t.Literal("Fail"), t.Literal("Nothing"), t.Literal("Unsupported")]),
            response: t.Optional(Text(2000)),
            kind: t.Optional(t.Union([t.Literal("public"), t.Literal("private"), t.Literal("reserved")])),
            // jobIds of the servers this one has heard announce themselves; uncapped, a cap would cap the server count
            roster: t.Array(Text(64)),
        }),
    },
    {
        name: "game.bug_report", description: "a bug report",
        writers: ["game"], readers: ["bot"], fromServer: true,
        data: t.Object({ userId: UserId, text: Text(4000) }),
    },
    {
        name: "game.player_report", description: "one player reporting another",
        writers: ["game"], readers: ["bot"], fromServer: true,
        data: t.Object({ reporterId: UserId, targetId: UserId, reason: Text(1000) }),
    },
    {
        name: "game.player_ban", description: "a ban, from any source",
        writers: ["game"], readers: ["bot"], fromServer: true,
        // displayReason: what the player is shown; privateReason: staff only. until: unix ms, absent for a permanent ban
        data: t.Object({ userId: UserId, source: ActionSource, by: t.Optional(UserId), displayReason: t.Optional(Text(1000)), privateReason: t.Optional(Text(1000)), until: t.Optional(t.Number()) }),
    },
    {
        name: "game.player_unban", description: "a ban lifted, from any source",
        writers: ["game"], readers: ["bot"], fromServer: true,
        data: t.Object({ userId: UserId, source: ActionSource, by: t.Optional(UserId) }),
    },
    {
        name: "game.player_kick", description: "a kick, from any source",
        writers: ["game"], readers: ["bot"], fromServer: true,
        data: t.Object({ userId: UserId, source: ActionSource, by: t.Optional(UserId), displayReason: t.Optional(Text(1000)), privateReason: t.Optional(Text(1000)) }),
    },
    {
        name: "game.join_leave", description: "a player joining or leaving a server",
        writers: ["game"], readers: ["bot"], fromServer: true,
        data: t.Object({ userId: UserId, joined: t.Boolean() }),
    },
    {
        name: "game.account_link", description: "a code shown to one player in game, to link their Discord account with /verify",
        writers: ["game"], readers: ["bot"], fromServer: true,
        // the code is a secret until used, which is why only the bot reads this. expiresAt: unix ms
        data: t.Object({ userId: UserId, code: t.String({ pattern: "^[A-Z0-9]{4}-[A-Z0-9]{4}$" }), expiresAt: t.Number({ minimum: 0 }) }),
    },
    {
        name: "game.save_export", description: "a save exported as a share code; the code itself is never sent",
        writers: ["game"], readers: ["bot"], fromServer: true,
        // currentBuild: exported off the plot, where slot is the one it was loaded from, if any.
        // whitelist/blacklist: who the code admits or refuses; listsChecked: the ids were confirmed to be accounts
        data: t.Object({
            userId: UserId,
            mode: t.Union([t.Literal("reference"), t.Literal("static")]),
            currentBuild: t.Boolean(),
            slot: t.Optional(t.Integer()),
            isPublic: t.Boolean(),
            expiration: t.Union([t.Literal("5m"), t.Literal("1h"), t.Literal("1d"), t.Literal("7d"), t.Literal("30d"), t.Literal("forever")]),
            whitelist: t.Array(UserId, { maxItems: 100 }),
            blacklist: t.Array(UserId, { maxItems: 100 }),
            listsChecked: t.Boolean(),
            contentHash: Text(128),
            blockCount: t.Integer({ minimum: 0 }),
        }),
    },
    {
        name: "game.save_import", description: "an attempt to import a share code, refused or carried out",
        writers: ["game"], readers: ["bot"], fromServer: true,
        // contentHash matches the export's, linking who loaded whose build. The code-derived fields are absent
        // when the code could not be read
        data: t.Object({
            userId: UserId,
            stage: t.Union([t.Literal("validate"), t.Literal("execute")]),
            outcome: t.Union([t.Literal("refused"), t.Literal("imported"), t.Literal("failed")]),
            reason: t.Optional(Text(1000)),
            creatorId: t.Optional(UserId),
            mode: t.Optional(t.Union([t.Literal("reference"), t.Literal("static")])),
            contentHash: t.Optional(Text(128)),
            blockCount: t.Optional(t.Integer({ minimum: 0 })),
            invalidBlocks: t.Optional(t.Integer({ minimum: 0 })),
            skippedInvalid: t.Optional(t.Boolean()),
            overwrote: t.Optional(t.Boolean()),
            shifted: t.Optional(t.Boolean()),
        }),
    },
    {
        name: "game.chat", description: "every player chat message, in every channel",
        writers: ["game"], readers: ["bot"], fromServer: true,
        // channel: the TextChannel's name; text: as the server's delivery callback sees it
        data: t.Object({ userId: UserId, channel: Text(100), text: Text(1000) }),
    },
    {
        name: "game.anticheat", description: "anti-cheat logs, anything abnormal",
        writers: ["game"], readers: ["bot"], fromServer: true,
        data: t.Object({ userId: t.Optional(UserId), kind: Text(100), details: t.Optional(Text(2000)) }),
    },
    {
        name: "game.malformed_remote", description: "a player kicked for a remote payload no unmodified client sends",
        writers: ["game"], readers: ["bot"], fromServer: true,
        // remote: its name; details: what the validator rejected, when it says
        data: t.Object({ userId: UserId, remote: Text(100), details: t.Optional(Text(2000)) }),
    },
    {
        name: "game.server_lifecycle", description: "server start and shutdown",
        writers: ["game"], readers: ["bot"], fromServer: true,
        data: t.Object({ state: t.Union([t.Literal("start"), t.Literal("shutdown")]) }),
    },
    {
        name: "game.server_stats", description: "player count and memory, about once a minute",
        writers: ["game"], readers: ["bot"], fromServer: true,
        data: t.Object({ players: t.Integer({ minimum: 0 }), maxPlayers: t.Integer({ minimum: 0 }), memoryMb: t.Number({ minimum: 0 }) }),
    },
    {
        name: "game.error", description: "script errors, datastore and save failures",
        writers: ["game"], readers: ["bot"], fromServer: true,
        // count: identical errors are merged game-side, so one event can stand for many
        data: t.Object({
            source: t.Union([t.Literal("script"), t.Literal("datastore"), t.Literal("save")]),
            message: Text(2000),
            stack: t.Optional(Text(4000)),
            count: t.Integer({ minimum: 1 }),
        }),
    },
    {
        name: "game.publish", description: "version number and place id on every deploy",
        writers: ["publish"], readers: ["bot"], fromServer: false,
        data: t.Object({ version: t.Integer({ minimum: 0 }), placeId: t.Integer({ minimum: 1 }) }),
    },
    {
        name: "bot.command", description: "commands from Discord to the game; the envelope's eventId is the command id",
        writers: ["bot"], readers: ["game", "bot"], fromServer: false,
        // targetJobId absent = every server
        data: t.Object({ name: Text(64), args: t.Optional(t.Record(t.String(), t.Unknown())), targetJobId: t.Optional(Text(64)) }),
    },
];

export type Topic = TopicDefinition & { check: TypeCheck<TSchema> };

export const envelopeSchema = t.Object({
    eventId: t.String({ minLength: 1, maxLength: 64 }),
    topic: t.String(),
    /** Unix ms when it happened at the source; becomes the Kafka record timestamp. */
    at: t.Number({ minimum: 0 }),
    server: t.Optional(t.Object({ jobId: t.String({ minLength: 1, maxLength: 64 }), placeVersion: t.Integer({ minimum: 0 }) })),
    data: t.Unknown(),
}, { additionalProperties: false });
export type Envelope = typeof envelopeSchema.static;

export namespace Topics
{
    export const all: ReadonlyMap<string, Topic> = new Map(definitions.map(d => [d.name, { ...d, check: TypeCompiler.Compile(d.data) }]));

    /** Why `role` may not publish this envelope, or undefined if it may. */
    export const rejectWrite = (role: Role, envelope: Envelope): string | undefined =>
    {
        const topic = all.get(envelope.topic);
        if (!topic) return `Unknown topic ${envelope.topic}`;
        if (!topic.writers.includes(role)) return `Not allowed to write ${topic.name}`;
        if (topic.fromServer && !envelope.server) return `${topic.name} needs the sending server`;
        if (!topic.fromServer && envelope.server) return `${topic.name} does not take a server`;
        if (!topic.check.Check(envelope.data)) {
            const first = topic.check.Errors(envelope.data).First();
            return `Invalid data for ${topic.name}: ${first ? `${first.path || "/"} ${first.message}` : "unknown"}`;
        }
        return undefined;
    };

    export const canRead = (role: Role, name: string) => all.get(name)?.readers.includes(role) ?? false;
}
