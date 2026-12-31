import { describe, expect, it } from "vite-plus/test";

import { buildEmacsPrReviewUrl } from "./emacsPrReviewUrl";

describe("buildEmacsPrReviewUrl", () => {
  it("builds emacs://pr-review URLs for GitHub pull requests and anchors", () => {
    expect(buildEmacsPrReviewUrl("https://github.com/pingdotgg/t3code/pull/1234")).toBe(
      "emacs://pr-review/github.com/pingdotgg/t3code/1234",
    );
    expect(
      buildEmacsPrReviewUrl("https://github.com/mwolson/emacs-shared/pull/42/files#discussion_r99"),
    ).toBe("emacs://pr-review/github.com/mwolson/emacs-shared/42?anchor=discussion_r99");
  });

  it("builds emacs://pr-review URLs for GitLab merge requests with nested groups", () => {
    expect(buildEmacsPrReviewUrl("https://gitlab.com/group/sub/repo/-/merge_requests/7")).toBe(
      "emacs://pr-review/gitlab.com/group/sub/repo/7",
    );
  });

  it("ignores unsafe fragments while keeping valid PR targets", () => {
    expect(buildEmacsPrReviewUrl("https://github.com/mwolson/repo/pull/9#bad/frag")).toBe(
      "emacs://pr-review/github.com/mwolson/repo/9",
    );
  });

  it("returns null for unsupported or unsafe URLs", () => {
    expect(buildEmacsPrReviewUrl("https://github.com/mwolson/repo/issues/5")).toBeNull();
    expect(buildEmacsPrReviewUrl("https://github.com/mwolson/repo/pull/0")).toBeNull();
    expect(buildEmacsPrReviewUrl("https://user:pass@github.com/mwolson/repo/pull/5")).toBeNull();
    expect(buildEmacsPrReviewUrl("https://github.com:8443/mwolson/repo/pull/5")).toBeNull();
    expect(buildEmacsPrReviewUrl("javascript:alert(1)")).toBeNull();
  });
});
