import { groupDraft, threadGroupEdits } from "@t3tools/client-runtime/thread-group-editor";
import { errorDisplayMessage } from "@t3tools/client-runtime/errors";
import { isScratchProject } from "@t3tools/client-runtime/state/projects";
import { runAtomCommand } from "@t3tools/client-runtime/state/runtime";
import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/shell";
import {
  resolveDraftSendGroup,
  type ThreadGroupDestination,
  threadGroupDestinations,
  threadGroupEditTargets,
  threadGroupName,
} from "@t3tools/client-runtime/state/thread-groups";
import {
  resolveThreadGroupHeadingAction,
  type ThreadGroupHeadingAction,
  type ThreadListGroupHeading,
} from "@t3tools/client-runtime/state/thread-list";
import {
  AuthOrchestrationOperateScope,
  type ScopedProjectRef,
  type ThreadGroup,
} from "@t3tools/contracts";
import * as Cause from "effect/Cause";
import { msg, part, plural } from "gt-i18n";

import { m } from "../../i18n/messages.ts";
import { openNewChatWithDraft } from "../../navigation/rootNavigation.ts";
import { randomUUID } from "../../platform/native.ts";
import { beginNewChatInGroup } from "../../state/newChat.ts";
import { appAtomRegistry } from "../../state/registry.ts";
import { readEnvironmentScope } from "../../state/server.ts";
import {
  connectedEnvironmentIdsAtom,
  environmentServerConfigsAtom,
  workspaceConnections,
} from "../../state/threadList.ts";
import {
  environmentProjects,
  environmentThreadShells,
  threadEnvironment,
} from "../../state/threads.ts";
import { alert, chooseOption, confirm, impactHaptic, prompt } from "../../ui/uikit.ts";
import * as Actions from "./threadListActions.ts";

// Native menus and prompts call these outside React, matching apps/mobile's threadGroupActions.ts.

type Thread = EnvironmentThreadShell;
type GroupChange = { readonly thread: Thread; readonly group: ThreadGroup | null };

function liveThreads(): ReadonlyArray<Thread> {
  return appAtomRegistry.get(environmentThreadShells.threadShellsAtom);
}

function liveThread(thread: Thread): Thread {
  return (
    liveThreads().find(
      (row) => row.id === thread.id && row.environmentId === thread.environmentId,
    ) ?? thread
  );
}

function canChange(threads: ReadonlyArray<Thread>): boolean {
  if (
    threads.every((thread) =>
      readEnvironmentScope(thread.environmentId, AuthOrchestrationOperateScope),
    )
  ) {
    return true;
  }
  alert(m(msg("Could not update group")), m(msg("This connection cannot change threads.")));
  return false;
}

/**
 * Moves threads into or out of groups, each on its own machine. A thread that changed group
 * since it was read keeps its newer group.
 */
async function setThreadGroups(changes: ReadonlyArray<GroupChange>) {
  const results = await Promise.all(
    changes.map(({ thread, group }) =>
      runAtomCommand(
        appAtomRegistry,
        threadEnvironment.setGroup,
        {
          environmentId: thread.environmentId,
          input: { threadId: thread.id, group, expectedGroup: thread.group ?? null },
        },
        { reportFailure: false },
      ),
    ),
  );
  const failures = results.flatMap((result) => (result._tag === "Failure" ? [result] : []));
  if (failures.length === 0) return;
  const count = failures.length;
  const error = Cause.squash(failures[0]!.cause);
  alert(
    count === results.length
      ? m(msg("Could not update group"))
      : m(
          msg`${plural(
            { count },
            {
              one: part`${{ count }} thread could not be updated`,
              other: part`${{ count }} threads could not be updated`,
            },
          )}`,
        ),
    (error instanceof Error ? errorDisplayMessage(error, m) : null) ??
      m(msg("Check the connection and try again.")),
  );
}

export function joinThreadGroup(input: Thread, group: ThreadGroup) {
  const thread = liveThread(input);
  if (thread.group?.id === group.id || !canChange([thread])) return;
  impactHaptic();
  void setThreadGroups([{ thread, group }]);
}

export function removeThreadFromGroup(input: Thread) {
  const thread = liveThread(input);
  if (!thread.group || !canChange([thread])) return;
  impactHaptic();
  void setThreadGroups([{ thread, group: null }]);
}

/** Asks for a name. Typing the name of a listed group joins it. */
export async function addThreadToNewGroup(input: Thread) {
  // Read before prompting so a move synced while the prompt is open is refused, not overwritten.
  const thread = liveThread(input);
  if (!canChange([thread])) return;
  const entered = await prompt({
    title: m(msg("New group")),
    message: m(msg("Threads in a group list together, also across projects and machines.")),
    placeholder: m(msg("Group name")),
    initialValue: "",
    confirmText: m(msg({ context: "verb, creates a thread group" })`Create`),
  });
  if (entered === undefined) return;
  const name = threadGroupName(entered);
  if (name === null) return;
  // Match only offered groups so typing a name cannot silently reopen a settled group.
  const group = appAtomRegistry
    .get(environmentThreadShells.listedThreadGroupsAtom)
    .find((listed) => listed.name.toLowerCase() === name.toLowerCase()) ?? {
    id: randomUUID(),
    name,
  };
  if (thread.group?.id === group.id) return;
  impactHaptic();
  await setThreadGroups([{ thread, group }]);
}

export function threadGroupDraft(group: ThreadGroup) {
  return groupDraft(group, liveThreads());
}

export function editThreadGroup(draft: ReturnType<typeof threadGroupDraft>) {
  const changes = threadGroupEdits(draft, liveThreads());
  const targets = changes.map(({ thread }) => thread);
  if (targets.length === 0 || !canChange(targets)) return;
  impactHaptic();
  void setThreadGroups(changes);
}

export async function ungroupThreadGroup(group: ThreadGroup) {
  if (!canChange(threadGroupEditTargets(liveThreads(), group.id))) return;
  const confirmed = await confirm({
    title: m(msg`Ungroup ${{ name: group.name }}?`),
    message: m(msg("Threads stay in their current lists.")),
    confirmText: m(msg("Ungroup threads")),
  });
  if (!confirmed) return;
  const targets = threadGroupEditTargets(liveThreads(), group.id);
  if (targets.length === 0 || !canChange(targets)) return;
  impactHaptic();
  await setThreadGroups(targets.map((thread) => ({ thread, group: null })));
}

/** Where "New thread in group" can open a draft, in the group's member order. */
export function resolveThreadGroupDestinations(
  group: ThreadGroup,
): ReadonlyArray<ThreadGroupDestination> {
  const members = threadGroupEditTargets(liveThreads(), group.id);
  const projectByKey = new Map(
    appAtomRegistry
      .get(environmentProjects.projectsAtom)
      .map((project) => [`${project.environmentId}:${project.id}`, project]),
  );
  const connectedIds = new Set(appAtomRegistry.get(connectedEnvironmentIdsAtom));
  const serverConfigs = appAtomRegistry.get(environmentServerConfigsAtom);
  const environmentLabelById = new Map(
    appAtomRegistry
      .get(workspaceConnections.environmentsAtom)
      .map((environment) => [environment.environmentId, environment.environmentLabel]),
  );
  return threadGroupDestinations({
    members,
    projectLabel: (projectRef) => {
      const project = projectByKey.get(`${projectRef.environmentId}:${projectRef.projectId}`);
      const config = serverConfigs.get(projectRef.environmentId);
      if (
        project === undefined ||
        project.archivedAt != null ||
        !connectedIds.has(projectRef.environmentId) ||
        config?.settings.threadGroupsEnabled !== true ||
        !readEnvironmentScope(projectRef.environmentId, AuthOrchestrationOperateScope)
      ) {
        return null;
      }
      return isScratchProject(project, config.scratchWorkspaceRoot)
        ? m(msg("No project"))
        : project.title;
    },
    environmentLabel: (environmentId) => environmentLabelById.get(environmentId) ?? null,
  });
}

/** Opens a new-thread draft on `projectRef` that joins `group` when sent. */
export function startNewThreadInGroupDestination(
  group: ThreadGroup,
  projectRef: ScopedProjectRef,
): void {
  const latestGroup = resolveDraftSendGroup(group, liveThreads(), true) ?? group;
  beginNewChatInGroup({
    environmentId: projectRef.environmentId,
    projectId: projectRef.projectId,
    group: latestGroup,
  });
  openNewChatWithDraft();
}

/**
 * Starts a new thread in `group`: opens NewChat directly when one project matches, or asks which
 * project to use when the group spans several projects or machines.
 */
export async function startNewThreadInGroup(group: ThreadGroup): Promise<void> {
  const destinations = resolveThreadGroupDestinations(group);
  if (destinations.length === 0) {
    alert(m(msg("Could not start thread")), m(msg("Check the connection and try again.")));
    return;
  }
  if (destinations.length === 1) {
    startNewThreadInGroupDestination(group, destinations[0]!.projectRef);
    return;
  }
  const index = await chooseOption(
    m(msg("New thread in group")),
    destinations.map((destination) => ({
      title: destination.environmentLabel
        ? `${destination.projectLabel} · ${destination.environmentLabel}`
        : destination.projectLabel,
      selected: false,
    })),
  );
  const chosen = index >= 0 ? destinations[index] : undefined;
  if (chosen !== undefined) startNewThreadInGroupDestination(group, chosen.projectRef);
}

/** A group heading's Pin, Settle, Snooze and Wake run the bulk thread actions on its threads. */
export async function runThreadGroupHeadingAction(
  heading: ThreadListGroupHeading,
  choice: Exclude<ThreadGroupHeadingAction, "snooze"> | { readonly snoozedUntil: string },
) {
  const plan = resolveThreadGroupHeadingAction({
    heading,
    action: typeof choice === "string" ? choice : "snooze",
    threads: liveThreads(),
    now: new Date().toISOString(),
  });
  switch (plan.kind) {
    case "pin":
      return void (await Actions.pinThreads(plan.threads));
    case "unpin":
      return void (await Actions.unpinThreads(plan.threads));
    case "settle":
      return void (await Actions.settleThreads(plan.threads));
    case "unsettle":
      return void (await Actions.unsettleThreads(plan.threads));
    case "unsnooze":
      return void (await Actions.unsnoozeThreads(plan.threads));
    case "snooze":
      if (typeof choice !== "string")
        await Actions.snoozeThreads(plan.threads, choice.snoozedUntil);
      return;
    case "cannot-snooze":
      alert(m(msg("Could not snooze group")), m(plan.reason));
  }
}
