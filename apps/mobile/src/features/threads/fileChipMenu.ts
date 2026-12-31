import { formatFilePathForClipboard } from "@t3tools/client-runtime/media-actions";
import { parseMarkdownFileLink } from "@t3tools/shared/markdownLinks";
import { fileBasename } from "@t3tools/shared/path";
import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import { resolveMarkdownLinkPresentation } from "../../lib/markdownLinks";
import type { MarkdownFileContextMenu } from "../../native/SelectableMarkdownText.types";
import { mSource, msg } from "gt-react-native";

import type { MessageResolver } from "../../i18n/messages";

import {
  isAbsolutePath,
  resolveFileLinkPath,
  resolveWorkspaceFilePath,
  resolveWorkspaceRelativeFilePath,
  workspaceFileMimeType,
} from "../files/filePath";

export interface FileChipTarget {
  readonly fullPath?: string;
  readonly relativePath?: string;
  readonly isDirectory?: boolean;
}

export function fileChipClipboardPath(
  target: FileChipTarget,
  action: "copy-full-path" | "copy-relative-path",
): string | undefined {
  const path = action === "copy-full-path" ? target.fullPath : target.relativePath;
  return path === undefined ? undefined : formatFilePathForClipboard(path, target.fullPath);
}

export function resolveFileChipTarget(
  href: string,
  workspaceRoot: string | null | undefined,
  homeDirectory?: string,
): FileChipTarget | null {
  const presentation = resolveMarkdownLinkPresentation(href);
  if (presentation.kind !== "file") return null;
  const isDirectory = /[\\/]$/.test(presentation.path);
  const path = resolveFileLinkPath(workspaceRoot, presentation.path, homeDirectory);
  if (path === null) return null;
  const relativePath = resolveWorkspaceRelativeFilePath(workspaceRoot, path);
  const fullPath = isAbsolutePath(path)
    ? path
    : workspaceRoot && relativePath
      ? resolveWorkspaceFilePath(workspaceRoot, relativePath)
      : undefined;
  if (!fullPath && !relativePath) return null;
  return {
    ...(fullPath ? { fullPath } : {}),
    ...(relativePath ? { relativePath } : {}),
    ...(isDirectory ? { isDirectory: true } : {}),
  };
}

function fileChipMetadata(target: FileChipTarget) {
  if (target.isDirectory) return null;
  const path = target.fullPath ?? target.relativePath;
  if (!path || /[\\/]$/.test(path)) return null;
  const name = fileBasename(path);
  if (!name) return null;
  const dot = name.lastIndexOf(".");
  const hasExtension = dot > 0 && dot < name.length - 1;
  if (!hasExtension && parseMarkdownFileLink(name)?.path !== name && !name.startsWith(".")) {
    return null;
  }
  return { path, name, mimeType: workspaceFileMimeType(name) };
}

/** Use literal resolved paths so encoded filename characters are not decoded twice. */
export function fileChipShareSource(target: FileChipTarget, threadId: ThreadId) {
  const metadata = fileChipMetadata(target);
  return metadata
    ? {
        name: metadata.name,
        mimeType: metadata.mimeType,
        resource: {
          _tag: "media-file" as const,
          threadId,
          path: metadata.path,
          disposition: "attachment" as const,
        },
      }
    : null;
}

export function fileChipMenu(
  target: FileChipTarget,
  resolve: MessageResolver = mSource,
  options?: {
    readonly canSave?: boolean;
    readonly resolveLibraryKind?: (mimeType: string) => "image" | "video" | null;
    /** Whether a turn of the thread changed the file, so its diff can open at it. */
    readonly canOpenInDiff?: boolean;
  },
): MarkdownFileContextMenu {
  const metadata = options?.canSave === false ? null : fileChipMetadata(target);
  const libraryKind = metadata ? (options?.resolveLibraryKind?.(metadata.mimeType) ?? null) : null;
  return {
    title: target.fullPath ?? target.relativePath ?? "",
    actions: [
      ...(options?.canOpenInDiff ? [{ id: "open-in-diff", title: resolve(msg("Open diff")) }] : []),
      ...(target.fullPath ? [{ id: "copy-full-path", title: resolve(msg("Copy full path")) }] : []),
      ...(target.relativePath
        ? [{ id: "copy-relative-path", title: resolve(msg("Copy relative path")) }]
        : []),
      { id: "open-file", title: resolve(msg("Open in file viewer")) },
      ...(libraryKind !== null
        ? [
            {
              id: "save-to-library",
              title:
                libraryKind === "video" ? resolve(msg("Save video")) : resolve(msg("Save image")),
            },
          ]
        : []),
      ...(metadata
        ? [
            {
              id: "save",
              title:
                libraryKind !== null
                  ? resolve(msg({ context: "verb, opens the system share sheet" })`Share`)
                  : resolve(msg("Save or share")),
            },
          ]
        : []),
    ],
  };
}
