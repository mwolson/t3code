export type NitroBackgroundRelayRoute =
  | { readonly kind: "default"; readonly url: null }
  | { readonly kind: "private"; readonly url: string }
  | {
      readonly kind: "disabled";
      readonly reason: "push-not-enabled" | "missing-url" | "invalid-url" | "primary-host";
    };

export interface NitroPersonalRelayBuildInput {
  readonly personalTeam: boolean;
  readonly iosPushRelay: boolean;
  readonly primaryRelayUrl: string;
  readonly backgroundUrl: string | undefined;
}

declare const __T3_IOS_PERSONAL_TEAM__: boolean | undefined;
declare const __T3_IOS_PERSONAL_PUSH_RELAY__: boolean | undefined;
declare const __T3_BACKGROUND_RELAY_URL__: string | undefined;

export function resolveNitroPersonalBackgroundRoute(
  input: NitroPersonalRelayBuildInput,
): NitroBackgroundRelayRoute {
  if (!input.personalTeam) {
    return { kind: "default", url: null };
  }
  if (!input.iosPushRelay) {
    return { kind: "disabled", reason: "push-not-enabled" };
  }
  const raw = input.backgroundUrl;
  if (typeof raw !== "string" || !raw.trim()) {
    return { kind: "disabled", reason: "missing-url" };
  }
  try {
    const url = new URL(raw.trim());
    if (
      url.protocol !== "https:" ||
      url.pathname !== "/" ||
      url.href.includes("?") ||
      url.href.includes("#") ||
      url.username ||
      url.password
    ) {
      return { kind: "disabled", reason: "invalid-url" };
    }
    const hostname = url.hostname.toLowerCase().replace(/\.+$/u, "");
    if (!hostname) {
      return { kind: "disabled", reason: "invalid-url" };
    }
    let primaryHostname: string | undefined;
    try {
      primaryHostname = new URL(input.primaryRelayUrl.trim()).hostname
        .toLowerCase()
        .replace(/\.+$/u, "");
    } catch {
      // An invalid primary URL cannot authorize a hosted background route.
    }
    if (hostname === primaryHostname || hostname === "t3.codes" || hostname.endsWith(".t3.codes")) {
      return { kind: "disabled", reason: "primary-host" };
    }
    url.hostname = hostname;
    return { kind: "private", url: url.origin };
  } catch {
    return { kind: "disabled", reason: "invalid-url" };
  }
}

export function readEmbeddedNitroPersonalRelayRoute(
  primaryRelayUrl: string,
): NitroBackgroundRelayRoute {
  const personalTeam =
    typeof __T3_IOS_PERSONAL_TEAM__ === "boolean" ? __T3_IOS_PERSONAL_TEAM__ : false;
  const iosPushRelay =
    typeof __T3_IOS_PERSONAL_PUSH_RELAY__ === "boolean" ? __T3_IOS_PERSONAL_PUSH_RELAY__ : false;
  const backgroundUrl =
    typeof __T3_BACKGROUND_RELAY_URL__ === "string" && __T3_BACKGROUND_RELAY_URL__.trim()
      ? __T3_BACKGROUND_RELAY_URL__.trim()
      : undefined;
  return resolveNitroPersonalBackgroundRoute({
    personalTeam,
    iosPushRelay,
    primaryRelayUrl,
    backgroundUrl,
  });
}
