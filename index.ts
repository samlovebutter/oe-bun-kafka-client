import { ConfigHandler } from "./Classes/ConfigHandler";
import { HttpHandler } from "./Classes/HttpHandler";
import { KafkaHandler } from "./Classes/KafkaHandler";
import { TokenHandler } from "./Classes/TokenHandler";
import type { Role } from "./Classes/Topics";

const config = await ConfigHandler.getOrGenerateConfig(Bun.file("./config.json"));

// one token per role; the role decides which topics a caller may write and read (see Classes/Topics.ts)
const placeholder = "REPLACE THIS TEXT WITH YOUR TOKEN OR PASSWORD (BETTER USE TOKENS)";
const tokenFiles: [Role, string][] = [["game", "GAME_TOKEN"], ["publish", "PUBLISH_TOKEN"], ["bot", "BOT_TOKEN"], ["observer", "OBSERVER_TOKEN"]];
const roles = new Map<string, Role>();
for (const [role, file] of tokenFiles) {
    const [token, isPlaceholder] = await TokenHandler.getOrGenerateToken(Bun.file(`./Access Tokens/${file}`), placeholder) as [string, boolean];
    if (isPlaceholder) continue;
    if (roles.has(token)) throw new Error(`${file} is the same as another role's token; every role needs its own`);
    roles.set(token, role);
}

// HTTP comes up first: until Kafka is reachable, writes answer 503 and the game keeps its queue
HttpHandler.init(config.port, token => token === undefined ? undefined : roles.get(token));
KafkaHandler.start(config);
