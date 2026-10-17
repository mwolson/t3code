import { describe, expect, it } from "@effect/vitest";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Redacted from "effect/Redacted";
import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import * as ServerConfig from "../config.ts";
import { BackgroundRelayConfig } from "./BackgroundRelayConfig.ts";
import * as Settings from "./BackgroundRelaySettings.ts";

const credential = `t3env_${"a".repeat(64)}_${"b".repeat(96)}`;
const makeSettings = Effect.gen(function* () {
  const config = yield* Layer.build(
    ServerConfig.layerTest(process.cwd(), { prefix: "t3code-background-relay-" }).pipe(
      Layer.provide(NodeServices.layer),
    ),
  );
  const base = yield* ServerSecretStore.make.pipe(
    Effect.provide(config),
    Effect.provide(NodeServices.layer),
  );
  const writes: string[] = [];
  const secrets = ServerSecretStore.ServerSecretStore.of({
    ...base,
    set: (name, bytes) =>
      base.set(name, bytes).pipe(Effect.tap(() => Effect.sync(() => writes.push(name)))),
  });
  const settings = yield* Settings.make.pipe(
    Effect.provideService(ServerSecretStore.ServerSecretStore, secrets),
  );
  return { settings, secrets, writes };
});

describe("BackgroundRelaySettings", () => {
  it.effect("writes one versioned secret, normalizes origins, and removes only that secret", () =>
    Effect.gen(function* () {
      const { settings, secrets, writes } = yield* makeSettings;
      expect(yield* settings.read).toBeUndefined();
      yield* settings.set({
        url: "https://background.example.test/",
        environmentCredential: Redacted.make(`${credential}\n`),
      });
      expect(writes).toEqual([Settings.SECRET]);
      const stored = new TextDecoder().decode(
        Option.getOrThrow(yield* secrets.get(Settings.SECRET)),
      );
      expect(JSON.parse(stored)).toEqual({
        version: 1,
        url: "https://background.example.test",
        issuer: "https://background.example.test",
        environmentCredential: credential,
      });
      const first = yield* settings.read;
      expect(first?.revision).toMatch(/^[0-9a-f]{64}$/u);
      expect(Object.isFrozen(first)).toBe(true);
      expect(JSON.stringify(first)).not.toContain(credential);
      expect((yield* settings.read)?.revision).toBe(first?.revision);
      yield* settings.set({
        url: "https://new.example.test",
        issuer: "https://issuer.example.test",
        environmentCredential: Redacted.make(credential),
      });
      expect((yield* settings.read)?.revision).not.toBe(first?.revision);
      expect(first?.url).toBe("https://background.example.test");
      yield* secrets.set("primary", new Uint8Array([1]));
      yield* settings.clear;
      expect(yield* settings.read).toBeUndefined();
      expect(Option.getOrThrow(yield* secrets.get("primary"))).toEqual(new Uint8Array([1]));
    }).pipe(Effect.provide(NodeCrypto.layer)),
  );

  it.effect("keeps environment overrides fixed ahead of the saved secret", () =>
    Effect.gen(function* () {
      const { settings } = yield* makeSettings;
      const before = yield* settings.read;
      yield* settings.set({
        url: "https://saved.example.test",
        environmentCredential: Redacted.make(credential),
      });
      expect(yield* settings.read).toBe(before);
      yield* settings.clear;
      expect(yield* settings.read).toBe(before);
      expect(before?.url).toBe("https://env.example.test");
    }).pipe(
      Effect.provideService(BackgroundRelayConfig, {
        url: "https://env.example.test",
        issuer: "https://env.example.test",
        environmentCredential: Redacted.make("env-credential"),
      }),
      Effect.provide(NodeCrypto.layer),
    ),
  );
});
