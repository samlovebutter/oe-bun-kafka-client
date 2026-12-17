import { t } from "elysia";
import type { TSchema } from "@sinclair/typebox";
import { TypeCompiler, type TypeCheck } from "@sinclair/typebox/compiler";

/** Who is calling, decided by which token they present. */
/**
 * observer reads the operational topics and writes nothing: no bot.command, no game.account_link codes, no chat,
 * reports or money. For a reader that is not trusted with those, such as a model answering in Discord.
 */
export type Role = "game" | "publish" | "bot" | "observer";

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
/**
 * Where a moderation action came from: the in-game admin panel, the anticheat, a Discord command, or the game's own
 * rules (a kick for a young account, a failed data load, a duplicate join).
 */
const ActionSource = t.Union([t.Literal("admin"), t.Literal("anticheat"), t.Literal("bot"), t.Literal("system")]);
/** Counts by key, such as block ids */
const Counts = t.Record(t.String({ maxLength: 64 }), t.Integer({ minimum: 0 }));
const Text = (maxLength: number) => t.String({ maxLength });

const definitions: TopicDefinition[] = [
    {
        name: "game.donation", description: "transactions that happened in the game",
        writers: ["game"], readers: ["bot"], fromServer: true,
        data: t.Object({ userId: UserId, productId: t.Integer(), robux: t.Integer({ minimum: 0 }), purchaseId: Text(64) }),
    },
    {
        name: "game.survey", description: "an anonymous player survey answer: stars and an optional comment",
        // no server, and the game rounds `at` to the hour: either would match the sender's join and leave events.
        // text: filtered by Roblox for everyone to see, absent when empty or when the filter could not check it.
        // A player answers once per game version
        writers: ["game"], readers: ["bot"], fromServer: false,
        data: t.Object({
            rating: t.Integer({ minimum: 1, maximum: 5 }),
            text: t.Optional(Text(1000)),
            device: t.Union([t.Literal("Desktop"), t.Literal("Touch"), t.Literal("Gamepad")]),
            placeVersion: t.Integer({ minimum: 0 }),
        }),
    },
    {
        name: "game.purchase_prompt", description: "a purchase prompt closing, bought or not",
        writers: ["game"], readers: ["bot"], fromServer: true,
        // closedPurchased: the prompt's own word; a purchase is only real with its receipt in game.donation
        data: t.Object({
            userId: UserId,
            kind: t.Union([t.Literal("product"), t.Literal("pass")]),
            id: t.Integer(),
            closedPurchased: t.Boolean(),
        }),
    },
    {
        name: "game.slot_op", description: "a slot loaded or saved through the save database, or a save refused",
        writers: ["game"], readers: ["bot", "observer"], fromServer: true,
        // ms: how long the database took; bytes: the row as served (load) or the save as Zstd (save, refused);
        // characters: the save's JSON length (refused); error: why it failed or was refused
        data: t.Object({
            userId: UserId,
            slot: t.Integer(),
            op: t.Union([t.Literal("load"), t.Literal("save"), t.Literal("refused")]),
            ms: t.Optional(t.Integer({ minimum: 0 })),
            bytes: t.Optional(t.Integer({ minimum: 0 })),
            characters: t.Optional(t.Integer({ minimum: 0 })),
            error: t.Optional(Text(500)),
        }),
    },
    {
        name: "game.command_execution", description: "the outcome of a bot.command on one server",
        writers: ["game"], readers: ["bot", "observer"], fromServer: true,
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
        name: "game.bug_report", description: "a bug report a player wrote",
        // the envelope's server and `at` place it beside that server's game.error events. details: data the game
        // attached, such as what a failed operation was given, cut to fit. Not filtered: no player sees it
        writers: ["game"], readers: ["bot"], fromServer: true,
        data: t.Object({
            userId: UserId,
            topic: Text(200),
            body: Text(4000),
            details: t.Optional(Text(4000)),
            device: t.Union([t.Literal("Desktop"), t.Literal("Touch"), t.Literal("Gamepad")]),
        }),
    },
    {
        name: "game.player_report", description: "one player reporting another on the same server",
        // targetName: the reported player's name when reported, since names change. The envelope's server and `at`
        // place it beside that server's chat and join/leave events. Not filtered: no player sees it
        writers: ["game"], readers: ["bot"], fromServer: true,
        data: t.Object({ reporterId: UserId, targetId: UserId, targetName: Text(50), reason: Text(200), body: Text(4000) }),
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
        name: "game.tutorial", description: "tutorial progress: each step reached and how it ended",
        writers: ["game"], readers: ["bot"], fromServer: true,
        // event: step (step 0 is the start) or the outcome; the outcome repeats the last step reached, which is
        // where a stopped player left. tutorial is "unknown" for an outcome with no step before it
        data: t.Object({
            userId: UserId,
            event: t.Union([t.Literal("step"), t.Literal("finished"), t.Literal("stopped"), t.Literal("skipped")]),
            tutorial: Text(50),
            step: t.Optional(t.Integer({ minimum: 0, maximum: 100 })),
            total: t.Optional(t.Integer({ minimum: 0, maximum: 100 })),
            firstTime: t.Optional(t.Boolean()),
        }),
    },
    {
        name: "game.join_leave", description: "a player joining or leaving a server",
        writers: ["game"], readers: ["bot"], fromServer: true,
        // session, on a leave: minutes on the server, minutes per play mode, and counts such as blocksPlaced and
        // slotsLoaded
        data: t.Object({
            userId: UserId,
            joined: t.Boolean(),
            session: t.Optional(t.Object({
                minutes: t.Number({ minimum: 0 }),
                modeMinutes: t.Optional(t.Record(t.String({ maxLength: 16 }), t.Number({ minimum: 0 }))),
                counts: t.Optional(Counts),
            })),
        }),
    },
    {
        name: "game.account_link", description: "a code shown to one player in game, to link their Discord account with /verify",
        writers: ["game"], readers: ["bot"], fromServer: true,
        // the code is a secret until used, which is why only the bot reads this. expiresAt: unix ms
        data: t.Object({ userId: UserId, code: t.String({ pattern: "^[A-Z0-9]{4}-[A-Z0-9]{4}$" }), expiresAt: t.Number({ minimum: 0 }) }),
    },
    {
        name: "game.save_export", description: "a save exported as a share code; the code itself is never sent",
        writers: ["game"], readers: ["bot", "observer"], fromServer: true,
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
        writers: ["game"], readers: ["bot", "observer"], fromServer: true,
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
            // the pasted text's shape, never the text: its size and the size of what was removed, in bytes; whether it
            // looks like a code; the distinct characters removed, sorted
            textLength: t.Optional(t.Integer({ minimum: 0 })),
            codeLike: t.Optional(t.Boolean()),
            illegal: t.Optional(Text(200)),
            illegalCount: t.Optional(t.Integer({ minimum: 0 })),
        }),
    },
    {
        name: "game.chat", description: "every player chat message, in every channel",
        writers: ["game"], readers: ["bot"], fromServer: true,
        // channel: the TextChannel's name; text: as the server's delivery callback sees it, absent once Roblox's
        // platform-integrated chat hides message text from game code (required from May 2027)
        data: t.Object({ userId: UserId, channel: Text(100), text: t.Optional(Text(1000)) }),
    },
    // game.block_content.*: player-typed content a block shows or plays to everyone. block: the block id. Each player,
    // block and value is sent once per server, up to 100 of each topic per player; a block's own default is not sent
    {
        name: "game.block_content.image", description: "an image id a block shows: Texture block, Particle Emitter, Tracer",
        writers: ["game"], readers: ["bot"], fromServer: true,
        data: t.Object({ userId: UserId, block: Text(50), assetId: Text(1000) }),
    },
    {
        name: "game.block_content.sound", description: "a sound id a Speaker plays",
        writers: ["game"], readers: ["bot"], fromServer: true,
        // volume: the speaker's, 0 to 10
        data: t.Object({ userId: UserId, block: Text(50), soundId: Text(1000), volume: t.Optional(t.Number({ minimum: 0, maximum: 10 })) }),
    },
    {
        name: "game.block_content.speech", description: "text a Text to Speech block speaks",
        writers: ["game"], readers: ["bot"], fromServer: true,
        data: t.Object({ userId: UserId, block: Text(50), text: Text(1000) }),
    },
    {
        name: "game.block_content.loud", description: "a Speaker's sound measured loud",
        writers: ["game"], readers: ["bot"], fromServer: true,
        // the speaker owner's client measured PlaybackLoudness holding 600+ for a second; peak and mean of that stretch,
        // 0 to 1000 for a plain sound, more with effects. volume: the speaker's, 0 to 10
        data: t.Object({
            userId: UserId,
            block: Text(50),
            soundId: Text(1000),
            volume: t.Optional(t.Number({ minimum: 0, maximum: 10 })),
            peak: t.Integer({ minimum: 0, maximum: 5000 }),
            mean: t.Integer({ minimum: 0, maximum: 5000 }),
        }),
    },
    {
        name: "game.heavy_effects", description: "a player detonating a lot of TNT or keeping a lot of particles alive",
        writers: ["game"], readers: ["bot"], fromServer: true,
        // kind tnt: count is TNT of theirs the server let detonate within the last `seconds`. kind particles: count is
        // the server's estimate of particles alive from their public Particle Emitters, `emitters` of them enabled.
        // Sent once a count reaches the game's limit, then at most once a minute per player and kind while still over
        data: t.Object({
            userId: UserId,
            kind: t.Union([t.Literal("tnt"), t.Literal("particles")]),
            count: t.Integer({ minimum: 0, maximum: 1000000000 }),
            seconds: t.Optional(t.Number({ minimum: 0 })),
            emitters: t.Optional(t.Integer({ minimum: 0 })),
        }),
    },
    {
        name: "game.lag_machine", description: "a player starting a ride with a build that scores as a lag machine",
        writers: ["game"], readers: ["bot"], fromServer: true,
        // the bot's lag machine score, worked out by the game from each block's lagWeight: count of the heaviest weighted
        // kind times its weight, over kinds, how many block kinds the build has. Public servers only, at most once
        // every 10 minutes per player
        data: t.Object({
            userId: UserId,
            score: t.Number({ minimum: 0 }),
            kind: t.String({ maxLength: 100 }),
            count: t.Integer({ minimum: 0 }),
            kinds: t.Integer({ minimum: 0 }),
        }),
    },
    {
        name: "game.anticheat", description: "anti-cheat logs, anything abnormal",
        writers: ["game"], readers: ["bot"], fromServer: true,
        // kind: the rule; details: what was measured against it; count: repeats of one player and rule merged game-side.
        // Signals are recorded, not acted on: a ban is game.player_ban
        data: t.Object({ userId: t.Optional(UserId), kind: Text(100), details: t.Optional(Text(2000)), count: t.Optional(t.Integer({ minimum: 1 })) }),
    },
    {
        name: "game.malformed_remote", description: "a player kicked for a remote payload no unmodified client sends",
        writers: ["game"], readers: ["bot", "observer"], fromServer: true,
        // remote: its name; details: what the validator rejected, when it says
        data: t.Object({ userId: UserId, remote: Text(100), details: t.Optional(Text(2000)) }),
    },
    {
        name: "game.server_lifecycle", description: "server start and shutdown",
        writers: ["game"], readers: ["bot", "observer"], fromServer: true,
        data: t.Object({ state: t.Union([t.Literal("start"), t.Literal("shutdown")]) }),
    },
    {
        name: "game.server_stats", description: "player count, memory and load, about once a minute",
        writers: ["game"], readers: ["bot", "observer"], fromServer: true,
        // the load fields cover the minute before, sampled once a second; ping is over the players on it now, absent
        // with nobody on it; highLoad: the mean physics rate fell below 45. Optional, as older servers send none
        data: t.Object({
            players: t.Integer({ minimum: 0 }), maxPlayers: t.Integer({ minimum: 0 }), memoryMb: t.Number({ minimum: 0 }),
            physicsFpsMean: t.Optional(t.Number({ minimum: 0 })), physicsFpsMin: t.Optional(t.Number({ minimum: 0 })),
            // fpsLow1Percent: frames per second over the slowest 1% of server frames in the window
            fpsLow1Percent: t.Optional(t.Number({ minimum: 0 })),
            heartbeatMsMax: t.Optional(t.Number({ minimum: 0 })), physicsStepMsMax: t.Optional(t.Number({ minimum: 0 })),
            pingMsMedian: t.Optional(t.Number({ minimum: 0 })), pingMsMax: t.Optional(t.Number({ minimum: 0 })),
            highLoad: t.Optional(t.Boolean()),
            // game.ServerRegion: the IATA code of the airport nearest the datacenter; empty when Roblox gives none
            region: t.Optional(t.String({ maxLength: 8 })),
            // databaseUp: whether the external save database answered its last request
            databaseUp: t.Optional(t.Boolean()),
            // inRideMode: the biggest builds in ride mode at the time, by block count, at most 5
            inRideMode: t.Optional(t.Array(t.Object({ userId: UserId, blocks: t.Integer({ minimum: 0 }) }), { maxItems: 5 })),
            instances: t.Optional(t.Integer({ minimum: 0 })),
            // instancesIn: instances under each service and each child of Workspace, about every ten minutes
            instancesIn: t.Optional(Counts),
            // memoryByTag: megabytes by Enum.DeveloperMemoryTag name, those of at least one
            memoryByTag: t.Optional(Counts),
            uptimeMinutes: t.Optional(t.Integer({ minimum: 0 })),
            // kafka: messages waiting, and lost since the last stats (past the queue cap, or refused here)
            kafka: t.Optional(t.Object({ queued: t.Integer({ minimum: 0 }), dropped: t.Integer({ minimum: 0 }) })),
            // tallies since the last stats: features (opened by players), refusals (normal building refusals such as
            // type limits), savedBuildsUsing (saves containing each block id)
            tallies: t.Optional(t.Record(t.String({ maxLength: 32 }), Counts)),
            // clients: per input device, the players' latest samples (frames per second over a few seconds,
            // memory, graphics quality where 0 is automatic)
            clients: t.Optional(t.Record(t.String({ maxLength: 16 }), t.Object({
                players: t.Integer({ minimum: 0 }),
                fpsMedian: t.Number({ minimum: 0 }),
                fpsMin: t.Number({ minimum: 0 }),
                memoryMbMedian: t.Number({ minimum: 0 }),
                qualityMedian: t.Number({ minimum: 0 }),
            }))),
        }),
    },
    {
        name: "game.error", description: "script errors, datastore and save failures",
        writers: ["game"], readers: ["bot", "observer"], fromServer: true,
        // count: identical errors are merged game-side, so one event can stand for many
        data: t.Object({
            // client: a player's client script errors, which the server takes only within a budget per player
            source: t.Union([t.Literal("script"), t.Literal("datastore"), t.Literal("save"), t.Literal("client")]),
            message: Text(2000),
            stack: t.Optional(Text(4000)),
            count: t.Integer({ minimum: 1 }),
        }),
    },
    {
        name: "game.publish", description: "version number and place id on every deploy",
        writers: ["publish"], readers: ["bot", "observer"], fromServer: false,
        // announce: post the newest changelog entry; restart: warn and restart outdated servers. Absent means true
        data: t.Object({ version: t.Integer({ minimum: 0 }), placeId: t.Integer({ minimum: 1 }), announce: t.Optional(t.Boolean()), restart: t.Optional(t.Boolean()) }),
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
