import { describe, expect, it, vi } from "vite-plus/test";

import { BackgroundRelayUrlInvalidError, resolveCloudPublicConfig } from "./publicConfig";

vi.mock("expo-constants", () => ({
  default: {
    expoConfig: {
      extra: {},
    },
  },
}));

describe("resolveCloudPublicConfig", () => {
  it("normalizes an independent background relay without changing T3 Connect", () => {
    expect(
      resolveCloudPublicConfig({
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
      resolveCloudPublicConfig({ relay: { backgroundUrl: "http://background.example.test" } }),
    ).toThrow(BackgroundRelayUrlInvalidError);
  });
  it.each(["not a URL", "https://relay.t3.codes"])(
    "disables invalid personal background config while preserving primary config (%j)",
    (backgroundUrl) => {
      expect(
        resolveCloudPublicConfig({
          iosPersonalTeamBuild: true,
          iosPushRelay: true,
          relay: { url: "https://primary.example.test", backgroundUrl },
        }).relay,
      ).toEqual({ url: "https://primary.example.test", backgroundUrl: null });
    },
  );
});
