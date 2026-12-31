import { describe, expect, it } from "vite-plus/test";

import { BackgroundRelayUrlInvalidError, parseCloudPublicConfig } from "./parseCloudPublicConfig";

describe("parseCloudPublicConfig", () => {
  it("normalizes an independent background relay without changing T3 Connect", () => {
    expect(
      parseCloudPublicConfig({
        relay: {
          url: "https://relay.example.test",
          backgroundUrl: " https://background.example.test/// ",
        },
      }).relay,
    ).toEqual({
      url: "https://relay.example.test",
      backgroundUrl: "https://background.example.test",
    });
  });

  it("rejects invalid background configuration instead of silently using the primary relay", () => {
    expect(() =>
      parseCloudPublicConfig({ relay: { backgroundUrl: "http://background.example.test" } }),
    ).toThrow(BackgroundRelayUrlInvalidError);
  });
  it.each(["not a URL", "https://relay.t3.codes"])(
    "disables invalid personal background config while preserving primary config (%j)",
    (backgroundUrl) => {
      expect(
        parseCloudPublicConfig({
          iosPersonalTeamBuild: true,
          iosPushRelay: true,
          relay: { url: "https://primary.example.test", backgroundUrl },
        }).relay,
      ).toEqual({ url: "https://primary.example.test", backgroundUrl: null });
    },
  );
});
