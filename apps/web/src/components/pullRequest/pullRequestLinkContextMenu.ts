import type { ContextMenuItem, ContextMenuSource } from "@t3tools/contracts/ipc";
import {
  type SourceControlDefinition,
  UNKNOWN_SOURCE_CONTROL_CLIENT,
} from "@t3tools/client-runtime/source-control-clients";

import { type M, mSource, getMessages, msg } from "gt-react";

import { writeTextToClipboard } from "~/hooks/useCopyToClipboard";
import type { MessageResolver } from "~/i18n/messages";
import { readLocalApi } from "~/localApi";
import { openRemoteEditorUrl } from "~/remoteOpen";

import { toastManager } from "../ui/toast";
import { buildEmacsPrReviewUrl } from "./emacsPrReviewUrl";

export type PullRequestLinkContextMenuAction = "copy-link" | "open-external" | "open-emacs";

export const openOnHostLabel = (
  host: SourceControlDefinition,
  resolve: MessageResolver = mSource,
): string =>
  host === UNKNOWN_SOURCE_CONTROL_CLIENT
    ? resolve(msg("Open on host"))
    : resolve(msg`Open on ${{ host: host.label }}`);

function pullRequestLinkContextMenuItems(
  openLabel: string,
  m: M,
  includeOpenInEmacs: boolean,
): readonly ContextMenuItem<PullRequestLinkContextMenuAction>[] {
  return [
    { id: "copy-link", label: m(msg("Copy link")), icon: "copy" },
    { id: "open-external", label: openLabel },
    ...(includeOpenInEmacs
      ? [{ id: "open-emacs" as const, label: m(msg`Open in ${{ editor: "Emacs" }}`) }]
      : []),
  ];
}

export async function showPullRequestLinkContextMenu({
  url,
  openLabel,
  openInEmacs = false,
  position,
  source,
}: {
  readonly url: string;
  readonly openLabel: string;
  readonly openInEmacs?: boolean;
  readonly position: { readonly x: number; readonly y: number };
  readonly source: ContextMenuSource;
}): Promise<void> {
  const m = await getMessages();
  const api = readLocalApi();
  if (!api) return;
  const emacsPrUrl = openInEmacs ? buildEmacsPrReviewUrl(url) : null;
  let action: PullRequestLinkContextMenuAction | null = null;
  try {
    action = await api.contextMenu.show(
      pullRequestLinkContextMenuItems(openLabel, m, emacsPrUrl !== null),
      position,
      source,
    );
  } catch {
    return;
  }
  try {
    if (action === "copy-link")
      await writeTextToClipboard(url, {
        target: "link",
        unavailableMessage: msg("Clipboard API is unavailable while copying link."),
        failureMessage: msg("Failed to copy link to the clipboard."),
      });
    else if (action === "open-external") await api.shell.openExternal(url);
    else if (action === "open-emacs" && emacsPrUrl !== null) {
      const opened = await openRemoteEditorUrl(emacsPrUrl);
      if (!opened) {
        toastManager.add({
          type: "error",
          title: m(msg("Could not open the link")),
        });
      }
    }
  } catch {
    toastManager.add({
      type: "error",
      title:
        action === "copy-link"
          ? m(msg("Could not copy the link"))
          : m(msg("Could not open the link")),
    });
  }
}
