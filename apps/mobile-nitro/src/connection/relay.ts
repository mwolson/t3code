import { DpopProof, ManagedRelay } from "@t3tools/client-runtime/relay";
import { RelayMobileClientId } from "@t3tools/contracts/relay";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import { RELAY_URL } from "../cloud/config.ts";
import { makeLoadOrCreateProofKey } from "../cloud/dpop.ts";
import { readEmbeddedNitroPersonalRelayRoute } from "../cloud/personalBackgroundRoute.ts";
import { t3Platform } from "../platform/native.ts";

// The Keychain-backed key reports as "expo-secure-store", the only native store the contract names.
const layerDpopSigner = DpopProof.layerSigner({
  keyStore: "expo-secure-store",
  loadOrCreateKey: Effect.suspend(() => makeLoadOrCreateProofKey(t3Platform())),
});

export const backgroundRelayRoute = readEmbeddedNitroPersonalRelayRoute(RELAY_URL);

export const layer = ManagedRelay.layer({
  relayUrl: RELAY_URL,
  backgroundRelayDisabled: backgroundRelayRoute.kind === "disabled",
  ...(backgroundRelayRoute.kind === "private"
    ? { backgroundRelayUrl: backgroundRelayRoute.url }
    : {}),
  clientId: RelayMobileClientId,
}).pipe(Layer.provideMerge(layerDpopSigner));
