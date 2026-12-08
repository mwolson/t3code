import { describe, expect, it } from "vite-plus/test";

import { ENRICHED_INLINE_FILE_LINK_REGEX } from "./enrichedLinkPresentation";
import { markdownForNativeRendering } from "./markdownDocument";
const render = (markdown: string) =>
  markdownForNativeRendering(markdown, ENRICHED_INLINE_FILE_LINK_REGEX);

describe("bare URLs next to CJK text", () => {
  it.each([
    [
      "参考链接：https://github.com/pingdotgg/t3code",
      "参考链接：<https://github.com/pingdotgg/t3code>",
    ],
    [
      "详见 https://github.com/pingdotgg/t3code，这里有说明",
      "详见 <https://github.com/pingdotgg/t3code>，这里有说明",
    ],
  ])("are wrapped for the native renderer: %s", (markdown, expected) => {
    expect(render(markdown)).toBe(expected);
  });

  it.each(["Control: see https://github.com/pingdotgg/t3code here", "参考：<https://example.com>"])(
    "are left alone when md4c already decides them: %s",
    (markdown) => {
      expect(render(markdown)).toBe(markdown);
    },
  );
});

describe("bare local paths with spaces", () => {
  it("wraps bare spaced POSIX and Windows image paths for the native renderer", () => {
    expect(
      render("![Flaming Star](/home/user/Photos/Flaming Star Nebula (IC 405) - close-up.png)"),
    ).toBe("![Flaming Star](</home/user/Photos/Flaming Star Nebula (IC 405) - close-up.png>)");
    expect(render(String.raw`![Win](C:\Users\me\My Photos\shot (1).png)`)).toBe(
      String.raw`![Win](<C:\\Users\\me\\My Photos\\shot (1).png>)`,
    );
  });
});
