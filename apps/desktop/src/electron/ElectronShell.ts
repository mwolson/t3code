import { MAC_PERMISSION_SETTINGS_URLS } from "../permissions/MacPermission.ts";
import {
  isLocalEditorFileUrl,
  REMOTE_CAPABLE_EDITOR_IDS,
  remoteSchemeForEditor,
} from "@t3tools/contracts/editor";
import type { SystemSettingsPane } from "@t3tools/contracts/ipc";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";

import * as Electron from "electron";

// Remote editor deep links and local editor file links must reach the OS handler.
const SAFE_WEB_PROTOCOLS = new Set(["http:", "https:"]);
const REMOTE_EDITOR_PROTOCOLS = new Set(
  REMOTE_CAPABLE_EDITOR_IDS.flatMap((id) => {
    const scheme = remoteSchemeForEditor(id);
    return scheme === undefined ? [] : [`${scheme}:`];
  }),
);

// "Use T3 Code in another app" opens these apps (apps/web/src/components/mcp/mcpApps.ts). Match
// each exact link shape the wizard sends, never a whole scheme.
const isAppLaunchUrl = (url: URL) =>
  url.protocol === "grokbot:" &&
  url.host === "app" &&
  url.pathname === "/v1/prompt" &&
  url.username.length === 0 &&
  url.password.length === 0 &&
  url.hash.length === 0 &&
  [...url.searchParams.keys()].join() === "text";

// Zed embeds [user@]host in the path; reject passwords and ports there.
const ZED_SSH_PATHNAME = /^\/(?:[^/@:]+@)?[^/@:]+\/.*$/;
// TRAMP URLs also forbid multi-hop pipes in the [user@]host segment.
const TRAMP_SSH_PATHNAME = /^\/(?:[^/@:|]+@)?[^/@:|]+\/.*$/;

const EMACS_PR_REVIEW_HOST = /^[A-Za-z0-9.-]+$/;
const EMACS_PR_REVIEW_SEGMENT = /^[A-Za-z0-9._-]+$/;
const EMACS_PR_REVIEW_NUMBER = /^[1-9][0-9]*$/;
const EMACS_PR_REVIEW_ANCHOR = /^[A-Za-z0-9._-]+$/;

// emacs-url-handler dispatches emacs://pr-review/<host>/<owner...>/<repo>/<number>.
const isEmacsPrReviewUrl = (url: URL) => {
  if (
    url.protocol !== "emacs:" ||
    url.host !== "pr-review" ||
    url.username.length > 0 ||
    url.password.length > 0 ||
    url.port.length > 0 ||
    url.hash.length > 0
  ) {
    return false;
  }
  const segments = url.pathname.startsWith("/") ? url.pathname.slice(1).split("/") : [];
  if (segments.length < 4) {
    return false;
  }
  const [host, ...rest] = segments;
  const number = rest.pop();
  if (
    host === undefined ||
    number === undefined ||
    !EMACS_PR_REVIEW_HOST.test(host) ||
    host.startsWith(".") ||
    host.endsWith(".") ||
    host.includes("..") ||
    !EMACS_PR_REVIEW_NUMBER.test(number) ||
    rest.some(
      (segment) => segment === "." || segment === ".." || !EMACS_PR_REVIEW_SEGMENT.test(segment),
    )
  ) {
    return false;
  }
  for (const [key, value] of url.searchParams.entries()) {
    if (key !== "anchor" || !EMACS_PR_REVIEW_ANCHOR.test(value)) {
      return false;
    }
  }
  return true;
};

const isRemoteEditorUrl = (url: URL) =>
  REMOTE_EDITOR_PROTOCOLS.has(url.protocol) &&
  url.username.length === 0 &&
  url.password.length === 0 &&
  (url.protocol === "zed:"
    ? url.host === "ssh" && ZED_SSH_PATHNAME.test(url.pathname)
    : url.protocol === "tramp:"
      ? (url.host === "ssh" || url.host === "sshx") && TRAMP_SSH_PATHNAME.test(url.pathname)
      : url.protocol === "jetbrains:"
        ? url.host === "gateway" &&
          url.pathname === "/ssh/environment" &&
          (url.searchParams.get("h") ?? "").length > 0
        : url.host === "vscode-remote" &&
          url.pathname.startsWith("/ssh-remote+") &&
          url.pathname.length > "/ssh-remote+".length);

export function parseSafeExternalUrl(rawUrl: unknown): Option.Option<string> {
  if (typeof rawUrl !== "string") {
    return Option.none();
  }

  try {
    const url = new URL(rawUrl);
    return SAFE_WEB_PROTOCOLS.has(url.protocol) ||
      isAppLaunchUrl(url) ||
      isEmacsPrReviewUrl(url) ||
      isRemoteEditorUrl(url) ||
      isLocalEditorFileUrl(url)
      ? Option.some(url.href)
      : Option.none();
  } catch {
    return Option.none();
  }
}

/** Links that open in the browser, for callers such as popups that carry no identity. */
export const parseWebExternalUrl = (rawUrl: unknown): Option.Option<string> =>
  Option.filter(parseSafeExternalUrl(rawUrl), (url) =>
    SAFE_WEB_PROTOCOLS.has(new URL(url).protocol),
  );

export class ElectronShell extends Context.Service<
  ElectronShell,
  {
    readonly openExternal: (rawUrl: unknown) => Effect.Effect<boolean>;
    readonly openSystemSettings: (pane: SystemSettingsPane) => Effect.Effect<boolean>;
    readonly copyText: (text: string) => Effect.Effect<void>;
    readonly showItemInFolder: (path: string) => Effect.Effect<void>;
  }
>()("@t3tools/desktop/electron/ElectronShell") {}

/** @public */
export const make = ElectronShell.of({
  openExternal: Effect.fn("ElectronShell.openExternal")(function (rawUrl) {
    return Option.match(parseSafeExternalUrl(rawUrl), {
      onNone: () => Effect.succeed(false),
      onSome: (externalUrl) =>
        Effect.promise(() =>
          Electron.shell.openExternal(externalUrl).then(
            () => true,
            () => false,
          ),
        ),
    });
  }),
  openSystemSettings: Effect.fn("ElectronShell.openSystemSettings")(function (pane) {
    return Effect.promise(() =>
      Electron.shell.openExternal(MAC_PERMISSION_SETTINGS_URLS[pane]).then(
        () => true,
        () => false,
      ),
    );
  }),
  copyText: Effect.fn("ElectronShell.copyText")(function (text) {
    return Effect.promise(() => Electron.clipboard.writeText(text).catch(() => undefined));
  }),
  showItemInFolder: Effect.fn("ElectronShell.showItemInFolder")(function (path) {
    return Effect.sync(() => Electron.shell.showItemInFolder(path));
  }),
});

export const layer = Layer.succeed(ElectronShell, make);
