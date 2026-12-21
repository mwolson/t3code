import {
  resolveNitroPersonalBackgroundRoute,
  type NitroPersonalRelayBuildInput,
} from "../src/cloud/personalBackgroundRoute.ts";
import { RELAY_URL } from "../src/cloud/config.ts";

interface BuildOptions {
  readonly transform?: { readonly define?: Readonly<Record<string, string>> };
}

function readBuildEnv(): Readonly<Record<string, string | undefined>> {
  const host = globalThis as {
    readonly process?: { readonly env?: Readonly<Record<string, string | undefined>> };
  };
  return host.process?.env ?? {};
}

function readBuildInput(): NitroPersonalRelayBuildInput {
  const env = readBuildEnv();
  const personalTeam = env.T3CODE_IOS_PERSONAL_TEAM === "1";
  const iosPushRelay = env.T3CODE_IOS_PERSONAL_PUSH_RELAY === "1";
  const backgroundUrl = env.T3CODE_BACKGROUND_RELAY_URL?.trim() || undefined;
  return {
    personalTeam,
    iosPushRelay,
    primaryRelayUrl: RELAY_URL,
    backgroundUrl,
  };
}

/**
 * Injects personal iOS background relay configuration into NitroUI bundles at build time.
 * Official builds (without T3CODE_IOS_PERSONAL_TEAM=1) keep upstream defaults unchanged.
 * Personal builds that opt into push fail fast if the background relay origin is invalid.
 */
export default function personalRelayDefine() {
  const input = readBuildInput();
  if (input.personalTeam && input.iosPushRelay) {
    const route = resolveNitroPersonalBackgroundRoute(input);
    if (route.kind !== "private") {
      const reason = route.kind === "disabled" ? route.reason : route.kind;
      throw new Error(
        `Invalid personal Nitro iOS background relay configuration (${reason}). ` +
          "Set T3CODE_BACKGROUND_RELAY_URL to a private HTTPS origin or disable T3CODE_IOS_PERSONAL_PUSH_RELAY.",
      );
    }
  }
  return {
    name: "t3-personal-relay-define",
    options(options: BuildOptions) {
      return {
        ...options,
        transform: {
          ...options.transform,
          define: {
            ...options.transform?.define,
            __T3_IOS_PERSONAL_TEAM__: JSON.stringify(input.personalTeam),
            __T3_IOS_PERSONAL_PUSH_RELAY__: JSON.stringify(input.iosPushRelay),
            __T3_BACKGROUND_RELAY_URL__: JSON.stringify(input.backgroundUrl ?? ""),
          },
        },
      };
    },
  };
}
