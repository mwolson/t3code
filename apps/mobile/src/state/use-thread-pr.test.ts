import { ProjectId, type VcsStatusResult, type ThreadPullRequestLink } from "@t3tools/contracts";
import { describe, expect, it } from "vite-plus/test";

import { presentThreadBranchStatusPr, resolveThreadPrSource } from "./thread-pr-presentation";

function linkedPr(
  number: number,
  overrides: Partial<ThreadPullRequestLink> = {},
): ThreadPullRequestLink {
  return {
    host: "github.com",
    repository: "t3tools/t3code",
    number,
    url: `https://github.com/t3tools/t3code/pull/${number}`,
    source: "manual",
    linkedAt: "2026-09-08T00:00:00.000Z",
    stack: null,
    snapshot: {
      state: "open",
      title: `Change ${number}`,
      headBranch: `change-${number}`,
      baseBranch: "main",
      isDraft: false,
      updatedAt: null,
      syncedAt: "2026-09-08T00:00:00.000Z",
    },
    ...overrides,
  };
}

describe("resolveThreadPrSource compatibility", () => {
  const legacyRef = {
    projectId: ProjectId.make("project"),
    repository: "t3tools/t3code",
    number: 1,
    url: "https://github.com/t3tools/t3code/pull/1",
  };
  const branchRef = { ...legacyRef, number: 2, url: "https://github.com/t3tools/t3code/pull/2" };

  it("uses snapshots without polling once the server config loads", () => {
    expect(
      resolveThreadPrSource(
        { pullRequests: [linkedPr(3)], linkedPullRequest: legacyRef, branchPullRequest: branchRef },
        true,
      ),
    ).toMatchObject({ linkedPresentation: { number: 3 }, pullRequestRef: null });
  });

  it("does not revive a removed modern link from the compatibility reference", () => {
    expect(
      resolveThreadPrSource(
        { pullRequests: [], linkedPullRequest: legacyRef, branchPullRequest: branchRef },
        true,
      ),
    ).toEqual({ linkedPresentation: null, pullRequestRef: branchRef });
  });
});

const pullRequest: NonNullable<VcsStatusResult["pr"]> = {
  number: 3774,
  title: "Desktop-style pull request indicator",
  url: "https://github.com/t3tools/t3code/pull/3774",
  baseRef: "main",
  headRef: "codex/desktop-style-pr-indicator",
  state: "merged",
};

describe("presentThreadBranchStatusPr", () => {
  const branchStatus = {
    refName: "codex/desktop-style-pr-indicator",
    pr: { ...pullRequest, state: "open" },
  } as VcsStatusResult;
  const thread = { branch: "codex/desktop-style-pr-indicator", pullRequests: [] };

  it("fills in the live branch pull request only when no current link blocks it", () => {
    expect(
      resolveThreadPrSource({ ...thread, linkedPullRequest: null, branchPullRequest: null }, true),
    ).toEqual({ linkedPresentation: null, pullRequestRef: null });
    expect(presentThreadBranchStatusPr(thread, branchStatus, true)).toMatchObject({
      number: 3774,
      state: "open",
      url: pullRequest.url,
      accessibilityLabel: "#3774 pull request open",
    });

    expect(
      presentThreadBranchStatusPr({ ...thread, branch: "main" }, branchStatus, true),
    ).toBeNull();
    const unsynced = [linkedPr(1, { snapshot: null })];
    expect(
      presentThreadBranchStatusPr({ ...thread, pullRequests: unsynced }, branchStatus, true),
    ).toBeNull();
    expect(
      presentThreadBranchStatusPr({ ...thread, pullRequests: [linkedPr(3)] }, branchStatus, false),
    ).toMatchObject({ number: 3774 });
  });
});
