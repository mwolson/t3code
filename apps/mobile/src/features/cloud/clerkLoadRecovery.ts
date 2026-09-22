import { useClerk } from "@clerk/expo";

import { type HeadlessReloadableClerk, useHeadlessClerkLoadRetry } from "./clerkLoadRecoveryCore";

export function useClerkLoadRetry(): (() => void) | null {
  const clerk: HeadlessReloadableClerk = useClerk();
  return useHeadlessClerkLoadRetry(clerk);
}
