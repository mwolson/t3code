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
});
