import { useAtomValue } from "@effect/atom-react";

import { browserClientOs } from "~/connection/clientMetadata";
import { useRemoteCapableEditors } from "~/remoteOpen";
import { usePrimaryEnvironmentId } from "~/state/environments";
import { serverEnvironment } from "~/state/server";

const SAFE_HOST = /^[A-Za-z0-9.-]+$/;
const SAFE_SEGMENT = /^[A-Za-z0-9._-]+$/;
const SAFE_NUMBER = /^[1-9][0-9]*$/;
const SAFE_ANCHOR = /^[A-Za-z0-9._-]+$/;

function isValidHost(host: string): boolean {
  return (
    SAFE_HOST.test(host) && !host.startsWith(".") && !host.endsWith(".") && !host.includes("..")
  );
}

function isValidSegment(segment: string): boolean {
  return segment !== "." && segment !== ".." && SAFE_SEGMENT.test(segment);
}

export function buildEmacsPrReviewUrl(rawUrl: string): string | null {
  let parsed: URL;
  try {
    parsed = new URL(rawUrl);
  } catch {
    return null;
  }
  if (
    (parsed.protocol !== "https:" && parsed.protocol !== "http:") ||
    parsed.username.length > 0 ||
    parsed.password.length > 0 ||
    parsed.port.length > 0 ||
    !isValidHost(parsed.hostname)
  ) {
    return null;
  }

  const segments = parsed.pathname.split("/").filter((segment) => segment.length > 0);
  let repoSegments: string[] | null = null;
  let number: string | null = null;

  const dashIndex = segments.indexOf("-");
  if (
    dashIndex >= 2 &&
    segments[dashIndex + 1] === "merge_requests" &&
    segments[dashIndex + 2] !== undefined
  ) {
    repoSegments = segments.slice(0, dashIndex);
    number = segments[dashIndex + 2]!;
  } else if (
    segments.length >= 4 &&
    (segments[2] === "pull" || segments[2] === "pulls") &&
    segments[3] !== undefined
  ) {
    repoSegments = segments.slice(0, 2);
    number = segments[3];
  }

  if (
    repoSegments === null ||
    number === null ||
    !SAFE_NUMBER.test(number) ||
    !repoSegments.every(isValidSegment)
  ) {
    return null;
  }

  const base = `emacs://pr-review/${parsed.hostname}/${repoSegments.join("/")}/${number}`;
  const rawAnchor = parsed.hash.startsWith("#") ? parsed.hash.slice(1) : "";
  if (rawAnchor.length > 0 && SAFE_ANCHOR.test(rawAnchor)) {
    return `${base}?anchor=${encodeURIComponent(rawAnchor)}`;
  }
  return base;
}

export function useCanOpenPrInEmacs(): boolean {
  const remoteCapableEditors = useRemoteCapableEditors();
  const primaryEnvironmentId = usePrimaryEnvironmentId();
  const primaryHasEmacsClient = useAtomValue(
    serverEnvironment.configValueAtom(primaryEnvironmentId),
    (config) => config?.availableEditors.includes("emacsclient") ?? false,
  );
  if (window.desktopBridge !== undefined) {
    return remoteCapableEditors.includes("emacsclient");
  }
  const os = browserClientOs(navigator);
  if (os === "iOS" || os === "Android") {
    return false;
  }
  return primaryHasEmacsClient;
}
