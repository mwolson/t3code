import { describe, expect, it } from "@effect/vitest";

import { resolveNitroPersonalBackgroundRoute } from "./personalBackgroundRoute.ts";

describe("resolveNitroPersonalBackgroundRoute", () => {
  it("keeps official builds on the default primary relay", () => {
    expect(
      resolveNitroPersonalBackgroundRoute({
        personalTeam: false,
        iosPushRelay: false,
        primaryRelayUrl: "https://relay.t3.codes",
        backgroundUrl: undefined,
      }),
    ).toEqual({ kind: "default", url: null });
  });

  it("disables background relay on personal builds when push opt-in is off", () => {
    expect(
      resolveNitroPersonalBackgroundRoute({
        personalTeam: true,
        iosPushRelay: false,
        primaryRelayUrl: "https://relay.t3.codes",
        backgroundUrl: "https://t3-relay.mikemail.work",
      }),
    ).toEqual({ kind: "disabled", reason: "push-not-enabled" });
  });

  it("accepts a private HTTPS origin for personal builds", () => {
    expect(
      resolveNitroPersonalBackgroundRoute({
        personalTeam: true,
        iosPushRelay: true,
        primaryRelayUrl: "https://relay.t3.codes",
        backgroundUrl: "https://T3-Relay.Mikemail.Work/",
      }),
    ).toEqual({ kind: "private", url: "https://t3-relay.mikemail.work" });
  });

  it("rejects primary, t3.codes, non-HTTPS, path, query, and credential URLs", () => {
    for (const [backgroundUrl, reason] of [
      ["", "missing-url"],
      ["http://t3-relay.mikemail.work", "invalid-url"],
      ["https://t3-relay.mikemail.work/v1", "invalid-url"],
      ["https://t3-relay.mikemail.work/?a=1", "invalid-url"],
      ["https://user:pass@t3-relay.mikemail.work", "invalid-url"],
      ["https://relay.t3.codes", "primary-host"],
      ["https://push.t3.codes", "primary-host"],
      ["https://t3.codes", "primary-host"],
    ] as const) {
      expect(
        resolveNitroPersonalBackgroundRoute({
          personalTeam: true,
          iosPushRelay: true,
          primaryRelayUrl: "https://relay.t3.codes",
          backgroundUrl,
        }),
      ).toEqual({ kind: "disabled", reason });
    }
  });
});
