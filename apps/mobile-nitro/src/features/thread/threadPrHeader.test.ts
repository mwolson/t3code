import type { VcsStatusResult } from "@t3tools/contracts/git";
import type { ThreadPullRequestLink } from "@t3tools/contracts/threadPullRequest";
import { describe, expect, it } from "vite-plus/test";

import { resolveThreadPrHeader } from "./threadPrHeader.ts";

function makeLink(
  number: number,
  overrides: {
    readonly state?: "open" | "closed" | "merged";
    readonly isDraft?: boolean;
    readonly checksState?: "passing" | "failing" | "pending" | null;
    readonly mergeability?: "mergeable" | "conflicting" | "unknown";
    readonly title?: string;
    readonly baseBranch?: string;
    readonly headBranch?: string;
    readonly updatedAt?: string;
    readonly stack?: ThreadPullRequestLink["stack"];
    readonly source?: ThreadPullRequestLink["source"];
    readonly noSnapshot?: boolean;
  } = {},
): ThreadPullRequestLink {
  return {
    host: "github.com",
    repository: "pingdotgg/t3code",
    number,
    url: `https://github.com/pingdotgg/t3code/pull/${number}`,
    source: overrides.source ?? "manual",
    linkedAt: "2026-12-20T00:00:00.000Z",
    snapshot: overrides.noSnapshot
      ? null
      : {
          title: overrides.title ?? `PR ${number}`,
          state: overrides.state ?? "open",
          isDraft: overrides.isDraft ?? false,
          baseBranch: overrides.baseBranch ?? "main",
          headBranch: overrides.headBranch ?? `branch-${number}`,
          reviewDecision: null,
          checksState: overrides.checksState ?? null,
          ...(overrides.mergeability === undefined ? {} : { mergeability: overrides.mergeability }),
          updatedAt: overrides.updatedAt ?? "2026-12-20T00:00:00.000Z",
          syncedAt: "2026-12-20T00:00:00.000Z",
        },
    stack: overrides.stack ?? null,
  };
}

describe("resolveThreadPrHeader", () => {
  it("returns null when no linked or branch PR exists", () => {
    expect(
      resolveThreadPrHeader({
        pullRequests: [],
        threadBranch: "feat/demo",
        statusBranch: "feat/demo",
        statusPr: null,
        platform: "android",
      }),
    ).toBeNull();
  });

  it("maps single PR icons per platform and includes conflict/checks in title", () => {
    const conflicting = resolveThreadPrHeader({
      pullRequests: [
        makeLink(42, { state: "open", mergeability: "conflicting", checksState: "failing" }),
      ],
      threadBranch: "branch-42",
      statusBranch: "branch-42",
      statusPr: null,
      platform: "android",
    });
    expect(conflicting).toMatchObject({
      kind: "single",
      icon: "arrow.triangle.pull",
      title: "#42 · Open · Has conflicts",
    });

    const draftAndroid = resolveThreadPrHeader({
      pullRequests: [makeLink(43, { isDraft: true })],
      threadBranch: "branch-43",
      statusBranch: "branch-43",
      statusPr: null,
      platform: "android",
    });
    expect(draftAndroid).toMatchObject({
      kind: "single",
      icon: "git.pull-request.draft",
      title: "#43 · Draft",
    });

    const draftIos = resolveThreadPrHeader({
      pullRequests: [makeLink(43, { isDraft: true })],
      threadBranch: "branch-43",
      statusBranch: "branch-43",
      statusPr: null,
      platform: "ios",
    });
    expect(draftIos).toMatchObject({
      kind: "single",
      icon: "circle.dashed",
      title: "#43 · Draft",
    });

    const closedIos = resolveThreadPrHeader({
      pullRequests: [makeLink(44, { state: "closed" })],
      threadBranch: "branch-44",
      statusBranch: "branch-44",
      statusPr: null,
      platform: "ios",
    });
    expect(closedIos).toMatchObject({
      kind: "single",
      icon: "xmark.circle",
      title: "#44 · Closed",
    });
  });

  it("falls back to live branch statusPr only when open, on the thread branch, and not dismissed", () => {
    const statusPr: NonNullable<VcsStatusResult["pr"]> = {
      number: 99,
      title: "Branch PR",
      url: "https://github.com/pingdotgg/t3code/pull/99",
      baseRef: "main",
      headRef: "feat/demo",
      state: "open",
    };
    const result = resolveThreadPrHeader({
      pullRequests: [],
      threadBranch: "feat/demo",
      statusBranch: "feat/demo",
      statusPr,
      platform: "android",
    });
    expect(result).toEqual({
      kind: "single",
      title: "#99 · Open",
      icon: "arrow.triangle.pull",
      target: { kind: "status", number: 99, url: statusPr.url },
    });

    expect(
      resolveThreadPrHeader({
        pullRequests: [],
        threadBranch: "feat/demo",
        statusBranch: "feat/demo",
        statusPr: { ...statusPr, state: "merged" },
        platform: "android",
      }),
    ).toBeNull();

    expect(
      resolveThreadPrHeader({
        pullRequests: [],
        threadBranch: "feat/other",
        statusBranch: "feat/demo",
        statusPr,
        platform: "android",
      }),
    ).toBeNull();

    expect(
      resolveThreadPrHeader({
        pullRequests: [makeLink(99, { source: "stack-dismissed" })],
        threadBranch: "feat/demo",
        statusBranch: "feat/demo",
        statusPr,
        platform: "android",
      }),
    ).toBeNull();
  });

  it("returns a multi-PR menu ordered by most recently active chain, base layer up", () => {
    const result = resolveThreadPrHeader({
      pullRequests: [
        makeLink(101, {
          title: "Base layer",
          baseBranch: "main",
          headBranch: "feat/a",
          updatedAt: "2026-12-20T01:00:00.000Z",
        }),
        makeLink(102, {
          title: "Top layer",
          baseBranch: "feat/a",
          headBranch: "feat/b",
          checksState: "failing",
          updatedAt: "2026-12-20T02:00:00.000Z",
        }),
      ],
      threadBranch: "feat/b",
      statusBranch: "feat/b",
      statusPr: null,
      platform: "android",
    });
    expect(result?.kind).toBe("multiple");
    if (result?.kind === "multiple") {
      expect(result.icon).toBe("square.stack.3d.up");
      expect(result.entries.map((entry) => entry.link.number)).toEqual([101, 102]);
      expect(result.entries[1]?.subtitle).toBe("Open · Checks need attention");
    }
  });
});
