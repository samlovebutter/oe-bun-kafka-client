import { t } from "elysia";
import { TypeCompiler } from "@sinclair/typebox/compiler";

const configSchema = t.Object({
    port: t.Integer({ minimum: 1, maximum: 65535 }),
    kafkaBrokers: t.Array(t.String({ minLength: 1 }), { minItems: 1 }),
    clientId: t.String({ minLength: 1 }),
    retentionDays: t.Number({ exclusiveMinimum: 0 }),
    cacheMinutes: t.Number({ exclusiveMinimum: 0 }),
});
export type Config = typeof configSchema.static;

const defaults: Config = {
    port: 1369,
    kafkaBrokers: ["localhost:9092"],
    clientId: "oe-kafka-client",
    retentionDays: 30,
    cacheMinutes: 30,
};

const checker = TypeCompiler.Compile(configSchema);

export namespace ConfigHandler
{
    export async function getOrGenerateConfig(configFile: Bun.BunFile): Promise<Config>
    {
        const name = configFile.name;
        if (!(await configFile.exists())) {
            await Bun.write(configFile, JSON.stringify(defaults, null, 4) + "\n");
            console.log(`${name}:`, "New config file was generated with defaults. Point kafkaBrokers at your Kafka.");
            return defaults;
        }

        // missing keys fall back to the defaults, so an older config keeps working after a key is added
        const config = { ...defaults, ...(await configFile.json()) };
        if (!checker.Check(config)) {
            const problems = [...checker.Errors(config)].map(e => `${e.path}: ${e.message}`);
            throw new Error(`${name} is invalid:\n  ${problems.join("\n  ")}`);
        }

        console.log(`${name}:`, "Config loaded.");
        return config;
    }
}
