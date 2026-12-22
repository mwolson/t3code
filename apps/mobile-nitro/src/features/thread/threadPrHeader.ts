import {
  isThreadPullRequestDismissed,
  resolveThreadCurrentPullRequestLink,
  resolveThreadPullRequestBadge,
  resolveThreadPullRequestChains,
  threadPullRequestKeyOf,
  visibleThreadPullRequests,
} from "@t3tools/client-runtime/thread-pull-requests";
import type { VcsStatusResult } from "@t3tools/contracts/git";
import type { PullRequestChecksState } from "@t3tools/contracts/pullRequest";
import type { ThreadPullRequestLink } from "@t3tools/contracts/threadPullRequest";
import { msg } from "gt-i18n";

import { m, type MessageResolver } from "../../i18n/messages.ts";
import { pullRequestStatus } from "../pull-requests/pullRequestPresentation.ts";

export type ThreadPrHeaderPlatform = "ios" | "android";

export interface ThreadPrHeaderMenuEntry {
  readonly id: string;
  readonly link: ThreadPullRequestLink;
  readonly title: string;
  readonly icon: string;
  readonly subtitle: string | undefined;
}

export type ThreadPrHeader =
  | {
      readonly kind: "single";
      readonly title: string;
      readonly icon: string;
      readonly target:
        | { readonly kind: "linked"; readonly link: ThreadPullRequestLink }
        | { readonly kind: "status"; readonly number: number; readonly url: string };
    }
  | {
      readonly kind: "multiple";
      readonly title: string;
      readonly icon: string;
      readonly entries: ReadonlyArray<ThreadPrHeaderMenuEntry>;
    };

const CHECKS_LABEL = {
  passing: msg("All checks passed"),
  failing: msg("Checks need attention"),
  pending: msg("Checks running"),
} as const satisfies Record<PullRequestChecksState, string>;

// UIKit bar buttons resolve real SF Symbols; Android's PierreSymbols handles both aliases.
const IOS_HEADER_ICONS: Readonly<Record<string, string>> = {
  "git.pull-request.closed": "xmark.circle",
  "git.pull-request.draft": "circle.dashed",
};

function platformHeaderIcon(icon: string, platform: ThreadPrHeaderPlatform): string {
  return platform === "ios" ? (IOS_HEADER_ICONS[icon] ?? icon) : icon;
}

function statusParts(
  snapshot: NonNullable<ThreadPullRequestLink["snapshot"]>,
  resolve: MessageResolver,
): ReadonlyArray<string> {
  const parts: string[] = [resolve(pullRequestStatus(snapshot).label)];
  if (snapshot.state === "open" && snapshot.mergeability === "conflicting") {
    parts.push(resolve(msg("Has conflicts")));
  } else if (!snapshot.isDraft && snapshot.checksState != null) {
    parts.push(resolve(CHECKS_LABEL[snapshot.checksState]));
  }
  return parts;
}

function activityAt(link: ThreadPullRequestLink): number {
  const ms = Date.parse(link.snapshot?.updatedAt ?? link.linkedAt);
  return Number.isNaN(ms) ? 0 : ms;
}

/**
 * Resolves the thread header's dedicated pull-request button from synced linked PRs,
 * falling back to the branch's live VCS status PR when no linked PR is current.
 */
export function resolveThreadPrHeader(input: {
  readonly pullRequests: ReadonlyArray<ThreadPullRequestLink> | undefined;
  readonly threadBranch: string | null;
  readonly statusBranch: string | null | undefined;
  readonly statusPr: VcsStatusResult["pr"] | undefined;
  readonly platform: ThreadPrHeaderPlatform;
  readonly resolve?: MessageResolver;
}): ThreadPrHeader | null {
  const resolve = input.resolve ?? m;
  const visible = visibleThreadPullRequests(input.pullRequests ?? []);
  const currentLink = resolveThreadCurrentPullRequestLink(visible);
  const badge = resolveThreadPullRequestBadge(visible);

  if (currentLink !== null && badge !== null) {
    const multiple = badge.kind === "stack" || badge.others > 0;
    if (!multiple) {
      const snapshot = currentLink.snapshot;
      const rawIcon = snapshot === null ? "arrow.triangle.pull" : pullRequestStatus(snapshot).icon;
      const details = snapshot === null ? [] : statusParts(snapshot, resolve);
      const title =
        details.length === 0
          ? `#${currentLink.number}`
          : `#${currentLink.number} · ${details.join(" · ")}`;
      return {
        kind: "single",
        title,
        icon: platformHeaderIcon(rawIcon, input.platform),
        target: { kind: "linked", link: currentLink },
      };
    }

    const chains = [...resolveThreadPullRequestChains(visible)].sort(
      (left, right) =>
        Math.max(...right.layers.map(activityAt)) - Math.max(...left.layers.map(activityAt)),
    );
    const entries: ThreadPrHeaderMenuEntry[] = chains.flatMap((chain) =>
      chain.layers.map((link) => {
        const rawIcon =
          link.snapshot === null ? "arrow.triangle.pull" : pullRequestStatus(link.snapshot).icon;
        const details = link.snapshot === null ? [] : statusParts(link.snapshot, resolve);
        return {
          id: `pr-header-${threadPullRequestKeyOf(link)}`,
          link,
          title: `#${link.number} ${link.snapshot?.title ?? link.repository}`,
          icon: platformHeaderIcon(rawIcon, input.platform),
          subtitle: details.length === 0 ? undefined : details.join(" · "),
        };
      }),
    );
    const title =
      badge.kind === "stack"
        ? `#${currentLink.number} (${badge.layers})`
        : `#${currentLink.number} (+${badge.others})`;
    return {
      kind: "multiple",
      title,
      icon: "square.stack.3d.up",
      entries,
    };
  }

  const statusPr = input.statusPr;
  if (
    statusPr == null ||
    statusPr.state !== "open" ||
    input.threadBranch === null ||
    input.statusBranch !== input.threadBranch ||
    isThreadPullRequestDismissed(input.pullRequests ?? [], statusPr.url)
  ) {
    return null;
  }
  const status = pullRequestStatus({ state: statusPr.state, isDraft: statusPr.isDraft === true });
  return {
    kind: "single",
    title: `#${statusPr.number} · ${resolve(status.label)}`,
    icon: platformHeaderIcon(status.icon, input.platform),
    target: { kind: "status", number: statusPr.number, url: statusPr.url },
  };
}
