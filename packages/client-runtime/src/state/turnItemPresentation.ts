import {
  ORCHESTRATION_V2_WORKSPACE_PREPARATION_FAILURE_CODE,
  type OrchestrationV2Run,
  NodeId,
  type OrchestrationV2Notification,
  type OrchestrationV2TurnItem,
} from "@t3tools/contracts";
import { mFallback, msg, part, plural, type M } from "gt-i18n";

import type { ThreadStructureTurnItem } from "./models.ts";

const WORKSPACE_PREPARATION_INPUT = "Preparing workspace";

/** Present old trial wakes through the notification UI, without changing durable data. */
export function presentLegacyWakeItem(
  item: OrchestrationV2TurnItem,
  resolve: M = mFallback,
): OrchestrationV2TurnItem {
  if (item.type !== "user_message" || item.createdBy !== "agent") return item;
  if (item.senderThreadId !== undefined || item.linkedSender !== undefined) return item;

  let notification: OrchestrationV2Notification | undefined;
  if (item.creationSource === "provider") {
    const commandCount = [
      ...item.text.matchAll(/^Background command completed(?: \(exit -?\d+\))?:/gmu),
    ].length;
    const taskCount = [...item.text.matchAll(/^Background task completed\./gmu)].length;
    const legacyKind =
      item.providerWake?.kind ?? (commandCount > 0 ? "background_command" : "background_task");
    const count = item.providerWake?.count ?? commandCount + taskCount;
    if (count > 0) {
      notification = {
        source: { kind: legacyKind === "background_command" ? "command" : "background_task" },
        outcome: "unknown",
        summary: resolve(
          msg`${plural(
            { count },
            {
              "=1": "Background task finished",
              other: part`${{ count }} background tasks finished`,
            },
          )}`,
        ),
        detail: item.text,
      };
    }
  } else if (item.creationSource === "server") {
    const taskIds = [
      ...new Set(
        [...item.text.matchAll(/^Delegated tasks? (.+?) reached (?:a )?terminal states?\./gmu)]
          .flatMap((match) => (match[1] ?? "").split(", "))
          .map((id) => id.trim())
          .filter((id) => id.length > 0),
      ),
    ].map((id) => NodeId.make(id));
    if (taskIds.length > 0) {
      notification = {
        source: { kind: "delegated_task", taskIds },
        outcome: "unknown",
        summary: resolve(
          msg`${plural(
            { count: taskIds.length },
            {
              "=1": "Delegated task finished",
              other: part`${{ count: taskIds.length }} delegated tasks finished`,
            },
          )}`,
        ),
        detail: item.text,
      };
    }
  }
  return notification === undefined ? item : { ...item, type: "notification", ...notification };
}

export function turnItemIsWorkspacePreparation(item: OrchestrationV2TurnItem): boolean {
  return (
    (item.type === "command_execution" && item.input === WORKSPACE_PREPARATION_INPUT) ||
    (item.status === "cancelled" &&
      (item.type === "run_interrupt_request" ||
        item.type === "run_interrupt_result" ||
        (item.type === "error" &&
          item.failure.code === ORCHESTRATION_V2_WORKSPACE_PREPARATION_FAILURE_CODE)))
  );
}

/** A reply the provider withdrew after a retry replaced it; it has nothing to show. */
export function turnItemIsWithdrawnReply(item: OrchestrationV2TurnItem): boolean {
  return (
    item.type === "assistant_message" &&
    item.status === "cancelled" &&
    item.text.length === 0 &&
    !item.attachments?.length
  );
}

export function workspacePreparationRetryRunIds(
  runs: ReadonlyArray<
    Pick<OrchestrationV2Run, "id" | "status" | "startedAt" | "workspacePreparation">
  >,
  items: ReadonlyArray<ThreadStructureTurnItem>,
): ReadonlySet<OrchestrationV2Run["id"]> {
  const stoppedRuns = new Map<OrchestrationV2Run["id"], "failed" | "interrupted">();
  for (const run of runs) {
    if (run.workspacePreparation === undefined) continue;
    if (
      run.status === "failed" ||
      (run.status === "interrupted" &&
        run.startedAt === null &&
        run.workspacePreparation.type === "worktree")
    ) {
      stoppedRuns.set(run.id, run.status);
    }
  }
  const retryable = new Set<OrchestrationV2Run["id"]>();
  if (stoppedRuns.size === 0) return retryable;
  for (const item of items) {
    if (item.runId === null) continue;
    const runStatus = stoppedRuns.get(item.runId);
    if (
      (runStatus === "failed" &&
        item.type === "error" &&
        item.status === "failed" &&
        item.failure.code === ORCHESTRATION_V2_WORKSPACE_PREPARATION_FAILURE_CODE) ||
      (runStatus === "interrupted" &&
        item.type === "command_execution" &&
        item.input === WORKSPACE_PREPARATION_INPUT &&
        item.status === "interrupted")
    ) {
      retryable.add(item.runId);
    }
  }
  return retryable;
}
