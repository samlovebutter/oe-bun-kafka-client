# oe-bun-kafka-client

The only thing that talks to Kafka. The game, the Discord bot and `npm run publish` talk to this instead, over
HTTP and WebSocket. It checks every message against its topic's schema, creates the topics on startup, serves
messages by time on request and pushes new ones over WebSocket.

Saves do not go through here; they stay on the database server.

### Pre-run
1. Install bun (https://bun.sh/docs/installation)
2. Clone this repo
3. cd to the repo
4. Run `bun install`
5. Run once: `config.json` and the token files in `Access Tokens` are generated. Replace every placeholder token
   with a real one, and set `kafkaBrokers` in `config.json` to your Kafka

### To run
Windows, for local development: `run.bat`. It starts a local Kafka in WSL in its own window (downloaded on the
first run into `~/.oe-kafka` inside WSL), then the client. Close the Kafka window to stop the broker.

Linux: `./run.sh` runs the client against the Kafka in `config.json`. For a local broker, run
`scripts/kafka-local.sh` first in another terminal.

### Config (`config.json`)

| Key | Default | Meaning |
| --- | --- | --- |
| `port` | `1369` | HTTP and WebSocket port |
| `kafkaBrokers` | `["localhost:9092"]` | Kafka bootstrap servers |
| `clientId` | `oe-kafka-client` | Client id this service uses towards Kafka |
| `retentionDays` | `30` | How long Kafka keeps messages; applied when a topic is created |
| `cacheMinutes` | `30` | How far back reads are answered from memory; older reads go to Kafka |

### Tokens (`Access Tokens`)

Every request carries `Authorization: Bearer <token>`. The token decides the role:

| File | Role | Writes | Reads |
| --- | --- | --- | --- |
| `GAME_TOKEN` | game | every `game.*` topic except `game.publish` | `bot.command` |
| `PUBLISH_TOKEN` | publish | `game.publish` | nothing |
| `BOT_TOKEN` | bot | `bot.command` | everything |
| `OBSERVER_TOKEN` | observer | nothing | the operational topics: `game.server_stats`, `game.server_lifecycle`, `game.error`, `game.publish`, `game.slot_op`, `game.save_export`, `game.save_import`, `game.malformed_remote`, `game.command_execution` |

### Message envelope

Every message, on every topic:

```jsonc
{
    "eventId": "uuid",          // unique per message; a resent duplicate is dropped
    "topic": "game.player_kick",
    "at": 1784850639123,        // unix ms when it happened at the source; the Kafka record timestamp
    "server": { "jobId": "...", "placeVersion": 123 }, // game.* topics only, except game.publish
    "data": { }                  // checked against the topic's schema, see Classes/Topics.ts
}
```

Kafka topic names cannot contain `/`, so `game/donation` is `game.donation`.

### Endpoints

| Method | Endpoint | Description | Parameters/Body |
| --- | --- | --- | --- |
| GET | /health | Whether Kafka is connected | |
| GET | /topics | Every topic, who writes and reads it | |
| POST | /messages | Publish a batch | `{ messages: Envelope[] }`, at most 500 |
| GET | /messages/:topic | Messages with `at` after `since` (exclusive) | `since` (unix ms), `limit` (at most 1000) |
| WS | /ws | Live feed | send `{ subscribe: string[] }`, then receive each new envelope |

`POST /messages` checks each message on its own and answers
`{ status: "ok", accepted, duplicates, rejected: [{ eventId, error }] }`, so one bad message does not cost the
rest of the batch. A `503` (`KAFKA_UNAVAILABLE`) means nothing was published; send the batch again later.

### Tests
With the client running: `bun test ./testing/tests.ts`
