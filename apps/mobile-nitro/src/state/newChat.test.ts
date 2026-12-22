import { pullRequestComposerContext } from "@t3tools/client-runtime/pull-request-agent-tasks";
import {
  DEFAULT_SERVER_SETTINGS,
  EnvironmentId,
  ProjectId,
  type ServerConfig,
  ThreadId,
} from "@t3tools/contracts";
import {
  formatComposerContextReference,
  threadContextRecord,
} from "@t3tools/shared/composerContextReferences";
import { Atom } from "effect/reactivity";
import { beforeEach, expect, it, vi } from "vite-plus/test";

const { enqueueNewChat, restoreDraftAttachments, configByEnv, shells } = vi.hoisted(() => ({
  enqueueNewChat: vi.fn<typeof import("./threadOutbox.ts").enqueueNewChat>(async () => ({
    queued: true,
  })),
  restoreDraftAttachments: vi.fn(),
  configByEnv: new Map<string, Partial<ServerConfig>>(),
  shells: {
    current: [] as ReadonlyArray<{
      readonly group?: { readonly id: string; readonly name: string } | null;
    }>,
  },
}));

const photo = {
  id: "photo",
  path: "composer-attachments/photo.png",
  name: "photo.png",
  mimeType: "image/png",
  sizeBytes: 10,
  kind: "image" as const,
  width: 1,
  height: 1,
  thumbnailPath: "",
};

vi.mock("../platform/native.ts", () => ({
  randomUUID: () => "thread",
  t3Platform: () => ({
    readCacheFile: async () => {
      const draft = appAtomRegistry.get(newChatDraftAtom);
      const newChat = { ...draft, threadId: "unsent", baseBranch: "release" };
      return JSON.stringify({
        version: 1,
        drafts: {
          "env:existing": { text: "Follow-up" },
          "env:queued": {
            text: "Queued",
            newChat: { ...newChat, threadId: "queued" },
            newChatPicks: { attachments: [photo] },
          },
          "env:sent": { text: "Sent", newChat: { ...newChat, threadId: "sent" } },
          "env:unsent": {
            text: "Check the build",
            newChat,
            newChatPicks: {
              modelSelection: { instanceId: "claude", model: "haiku" },
              runtimeMode: "approval-required",
              attachments: [photo],
            },
          },
        },
      });
    },
    writeCacheFile: async () => {},
  }),
}));
vi.mock("./composerAttachments.ts", () => ({
  draftAttachmentsAtom: (key: string) => Atom.map(attachmentsAtom, (drafts) => drafts[key] ?? []),
  draftImportsPending: () => false,
  readDraftAttachments: (key: string) => appAtomRegistry.get(attachmentsAtom)[key] ?? [],
  restoreDraftAttachments: (
    key: string,
    environmentId: EnvironmentId,
    attachments: ReadonlyArray<typeof photo>,
  ) => {
    restoreDraftAttachments(key, environmentId, attachments);
    appAtomRegistry.update(attachmentsAtom, (current) => ({ ...current, [key]: attachments }));
  },
  moveDraftAttachments: (from: string, to: string) => {
    const moved = appAtomRegistry.get(attachmentsAtom)[from] ?? [];
    if (moved.length === 0) return;
    appAtomRegistry.update(attachmentsAtom, (current) => {
      const { [from]: _removed, ...rest } = current;
      return { ...rest, [to]: [...(current[to] ?? []), ...moved] };
    });
  },
}));
vi.mock("../features/notifications/pushRegistration.ts", () => ({
  armLiveActivityForLocalWork: () => {},
}));
vi.mock("../features/voice/voiceSession.ts", () => ({
  globalVoiceSession: { cancel: vi.fn() },
}));
vi.mock("../i18n/messages.ts", () => ({ m: String }));
vi.mock("./preferences.ts", () => ({
  readPreferences: () => ({ useLastProjectForNewThreads: false, lastThreadProject: null }),
  savePreferences: async () => {},
}));
vi.mock("./server.ts", () => ({
  serverEnvironment: {
    configValueAtom: (environmentId: string) => Atom.make(configByEnv.get(environmentId) ?? null),
  },
}));
vi.mock("./threadOutbox.ts", () => ({
  enqueueNewChat,
  pendingTasksAtom: Atom.make([]),
  startThreadOutbox: vi.fn(async () => true).mockImplementationOnce(() => outboxReady.promise),
  threadPendingMessageAtom: (key: string) => (key === "env:queued" ? queued : Atom.make(null)),
}));
vi.mock("./threads.ts", () => ({
  environmentThreadShells: {
    threadShellAtom: ({ threadId }: { threadId: string }) =>
      Atom.make(threadId === "sent" ? {} : null),
    get threadShellsAtom() {
      return Atom.make(shells.current);
    },
  },
  composerSettingsAtom: ({
    environmentId,
    threadId,
  }: {
    readonly environmentId: string;
    readonly threadId: string;
  }) => {
    if (threadId !== "unsent" && threadId !== "photo-only") {
      return Atom.make({ modelSelection: { instanceId: "codex", model: "gpt-5" } });
    }
    const key = `${environmentId}:${threadId}`;
    let atom = settingsByKey.get(key);
    if (!atom) {
      atom = key === "env:unsent" ? unsentSettings : Atom.make<object>({}).pipe(Atom.keepAlive);
      settingsByKey.set(key, atom);
    }
    return atom;
  },
  environmentProjects: {
    projectAtom: () =>
      Atom.make({ id: "project", title: "Project", workspaceRoot: "/repo", scripts: [] }),
  },
}));

import * as drafts from "./composerDrafts.ts";
import {
  beginNewChatFromPullRequest,
  beginNewChatInGroup,
  newChatDraftAtom,
  newChatSent,
  pendingTasksAtom,
  resetNewChat,
  selectNewChatProject,
  restoreUnsentNewChats,
  sendNewChat,
  startNewChat,
  updateNewChat,
} from "./newChat.ts";
import { appAtomRegistry } from "./registry.ts";
import { addPullRequestContext, readPendingReviewComments } from "./reviewComments.ts";
import { composerSettingsAtom } from "./threads.ts";

const unsentSettings = Atom.make<object>({}).pipe(Atom.keepAlive);
const attachmentsAtom = Atom.make<Readonly<Record<string, ReadonlyArray<typeof photo>>>>({}).pipe(
  Atom.keepAlive,
);
const settingsByKey = new Map<string, ReturnType<typeof Atom.make<object>>>();
const queued = Atom.make<object | null>({}).pipe(Atom.keepAlive);
const outboxReady = Promise.withResolvers<boolean>();

const pullRequestReference = "https://github.com/acme/repo/pull/123";

beforeEach(() => {
  enqueueNewChat.mockClear();
  configByEnv.clear();
  shells.current = [];
  beginNewChatFromPullRequest({
    environmentId: EnvironmentId.make("env"),
    projectId: ProjectId.make("project"),
    pullRequestReference,
  });
});

const send = (overrides: { readonly isGitRepo?: boolean } = {}) => {
  const draft = appAtomRegistry.get(newChatDraftAtom);
  if (draft === null) throw new Error("no draft");
  return startNewChat({
    draft: { ...draft, threadId: ThreadId.make("thread") },
    text: "hello",
    attachments: [],
    currentBranch: "main",
    isGitRepo: overrides.isGitRepo ?? true,
    tracksGitRepositories: false,
  });
};

it("reopens only the unsent draft and moves its content when switching environments", async () => {
  const pending = () => appAtomRegistry.get(pendingTasksAtom(undefined));
  const restoring = restoreUnsentNewChats();
  await drafts.waitForComposerDraftsLoaded();
  expect(pending()).toEqual([]);
  outboxReady.resolve(false);
  await restoring;
  expect(pending()).toEqual([]);
  expect(restoreDraftAttachments).not.toHaveBeenCalled();
  const saved = drafts.readComposerDraft("env:unsent").newChat!;
  const fresh = { ...saved, threadId: ThreadId.make("fresh") };
  drafts.setComposerDraftText("env:fresh", "Typed offline");
  drafts.setNewChatTarget(fresh, { runtimeMode: "approval-required", attachments: [] });
  expect(pending()).toMatchObject([{ title: "Typed offline", draft: fresh }]);
  await restoreUnsentNewChats();
  expect(appAtomRegistry.get(unsentSettings)).toEqual({
    modelSelection: { instanceId: "claude", model: "haiku" },
    runtimeMode: "approval-required",
  });
  expect(restoreDraftAttachments).toHaveBeenCalledWith("env:unsent", "env", [photo]);
  expect(restoreDraftAttachments).toHaveBeenCalledTimes(1);
  appAtomRegistry.set(queued, null);
  expect(appAtomRegistry.get(pendingTasksAtom("env:unsent"))).toMatchObject([{ draft: fresh }]);
  expect(drafts.readComposerDraft("env:sent")).toEqual({ text: "Sent", records: [] });
  drafts.forgetNewChatTarget("env:fresh");
  expect(saved.baseBranch).toBe("release");
  expect(pending()).toMatchObject([{ title: "Check the build", draft: saved }]);

  const mention = threadContextRecord(
    { environmentId: EnvironmentId.make("env"), threadId: ThreadId.make("ref") },
    "Build",
  );
  drafts.addComposerDraftRecord("env:unsent", mention);
  drafts.setComposerDraftText(
    "env:unsent",
    `Check the build ${formatComposerContextReference(mention)}`,
  );
  const chip = pullRequestComposerContext(
    {
      number: 123,
      title: "Fix the build",
      url: pullRequestReference,
      headBranch: "fix-build",
      baseBranch: "main",
      state: "open",
      isDraft: false,
    },
    "pr-unsent",
  );
  addPullRequestContext(
    { environmentId: EnvironmentId.make("env"), threadId: ThreadId.make("unsent") },
    chip,
  );

  appAtomRegistry.set(newChatDraftAtom, saved);
  const other = EnvironmentId.make("other");
  configByEnv.set("other", {
    settings: DEFAULT_SERVER_SETTINGS,
    providers: [],
  });
  expect(updateNewChat({ environmentId: other, projectId: null })).toBe(true);
  expect(drafts.readComposerDraft("env:unsent")).toEqual({ text: "", records: [] });
  expect(drafts.readComposerDraft("other:unsent")).toMatchObject({
    text: `Check the build ${formatComposerContextReference(mention)}`,
    records: [mention],
    newChat: { environmentId: other, projectId: null },
  });
  // Even before a destination project is picked, the moved draft stays reachable in Unsent.
  expect(pending()).toMatchObject([
    {
      draftKey: "other:unsent",
      environmentId: other,
      projectId: null,
    },
  ]);
  expect(appAtomRegistry.get(attachmentsAtom)["env:unsent"]).toBeUndefined();
  expect(appAtomRegistry.get(attachmentsAtom)["other:unsent"]).toEqual([photo]);
  expect(
    readPendingReviewComments({
      environmentId: EnvironmentId.make("env"),
      threadId: ThreadId.make("unsent"),
    }),
  ).toEqual([]);
  expect(
    readPendingReviewComments({ environmentId: other, threadId: ThreadId.make("unsent") }),
  ).toMatchObject([{ record: chip }]);
  // Destination has no `claude/haiku` provider, so the model pick drops while runtimeMode stays.
  expect(appAtomRegistry.get(unsentSettings)).toEqual({});
  expect(
    appAtomRegistry.get(
      composerSettingsAtom({ environmentId: other, threadId: ThreadId.make("unsent") }),
    ),
  ).toEqual({ runtimeMode: "approval-required" });

  selectNewChatProject(other, ProjectId.make("next"));
  expect(pending()).toMatchObject([
    {
      draftKey: "other:unsent",
      environmentId: other,
      projectId: ProjectId.make("next"),
    },
  ]);

  drafts.forgetNewChatTarget("other:unsent");
  expect(pending()).toEqual([]);
});

it("prefers content typed on the shown environment over a disabled saved environment", () => {
  const disabled = EnvironmentId.make("disabled");
  const shown = EnvironmentId.make("shown");
  const target = EnvironmentId.make("target");
  const threadId = ThreadId.make("fallback-thread");
  const draft = {
    threadId,
    environmentId: disabled,
    projectId: ProjectId.make("old-project"),
    workspaceMode: null,
    baseBranch: null,
    startFromOrigin: null,
    repositories: null,
  };
  appAtomRegistry.set(newChatDraftAtom, draft);
  drafts.setComposerDraftText(`${disabled}:${threadId}`, "Old text on disabled");
  drafts.setNewChatTarget(draft, { attachments: [] });
  drafts.setComposerDraftText(`${shown}:${threadId}`, "Typed on shown");

  // Non-environment edits (like toggling worktree) never move typed text onto the disabled host.
  expect(updateNewChat({ workspaceMode: "worktree" })).toBe(false);
  expect(drafts.readComposerDraft(`${shown}:${threadId}`).text).toBe("Typed on shown");
  expect(drafts.readComposerDraft(`${disabled}:${threadId}`).text).toBe("Old text on disabled");

  // Picking a project on `shown` keeps what was typed there and leaves `disabled` untouched.
  expect(
    updateNewChat(
      { environmentId: shown, projectId: ProjectId.make("shown-project") },
      { fromEnvironmentId: shown },
    ),
  ).toBe(false);
  expect(drafts.readComposerDraft(`${shown}:${threadId}`).text).toBe("Typed on shown");
  expect(drafts.readComposerDraft(`${disabled}:${threadId}`).text).toBe("Old text on disabled");

  // Switching from `shown` (when `draft.environmentId` was disabled) moves what was typed on `shown`.
  appAtomRegistry.set(newChatDraftAtom, draft);
  expect(
    updateNewChat(
      { environmentId: target, projectId: ProjectId.make("target-project") },
      { fromEnvironmentId: shown },
    ),
  ).toBe(true);
  expect(drafts.readComposerDraft(`${shown}:${threadId}`).text).toBe("");
  expect(drafts.readComposerDraft(`${target}:${threadId}`).text).toBe("Typed on shown");
  expect(drafts.readComposerDraft(`${disabled}:${threadId}`).text).toBe("Old text on disabled");

  drafts.forgetNewChatTarget(`${disabled}:${threadId}`);
  drafts.forgetNewChatTarget(`${target}:${threadId}`);
});

it("starts a pull request chat switched to the current checkout without the pull request", async () => {
  updateNewChat({ workspaceMode: "local" });
  await send();
  expect(enqueueNewChat.mock.calls[0]?.[0]).toMatchObject({ workspaceMode: "local" });
  expect(enqueueNewChat.mock.calls[0]?.[0].pullRequestReference).toBeUndefined();
});

it("keeps the pull request when the draft switches back to a new worktree", async () => {
  updateNewChat({ workspaceMode: "local" });
  updateNewChat({ workspaceMode: "worktree" });
  await send();
  expect(enqueueNewChat.mock.calls[0]?.[0]).toMatchObject({
    workspaceMode: "worktree",
    pullRequestReference,
  });
});

it("drops the pull request when the project cannot take a worktree", async () => {
  await send({ isGitRepo: false });
  expect(enqueueNewChat.mock.calls[0]?.[0]).toMatchObject({ workspaceMode: "local" });
  expect(enqueueNewChat.mock.calls[0]?.[0].pullRequestReference).toBeUndefined();
});

it("keeps the pull request chip for retry when the outbox could not be read", async () => {
  const ref = { environmentId: EnvironmentId.make("env"), threadId: ThreadId.make("thread") };
  const chip = pullRequestComposerContext(
    {
      number: 123,
      title: "Fix the build",
      url: pullRequestReference,
      headBranch: "fix-build",
      baseBranch: "main",
      state: "open",
      isDraft: false,
    },
    "pr-123",
  );
  addPullRequestContext(ref, chip);
  enqueueNewChat.mockResolvedValueOnce(null);

  expect((await send()).failure).toEqual(expect.any(String));
  expect((await send()).failure).toBeNull();
  expect(enqueueNewChat.mock.calls[1]?.[0].context?.records).toEqual([chip]);
});

it("holds an incoming share until the sent draft is reset, and releases it when the send throws", async () => {
  const sent = appAtomRegistry.get(newChatDraftAtom)!;
  const outbox = Promise.withResolvers<{ readonly queued: boolean }>();
  enqueueNewChat.mockReturnValueOnce(outbox.promise);
  const sending = sendNewChat(sent.threadId, async () => {
    await send();
    resetNewChat(sent);
  });
  const shareTarget = newChatSent(sent.threadId).then(() => appAtomRegistry.get(newChatDraftAtom));
  outbox.resolve({ queued: true });
  expect(await shareTarget).not.toBe(sent);
  await sending;

  const failing = sendNewChat(sent.threadId, () => Promise.reject(new Error("disk full")));
  await newChatSent(sent.threadId);
  await expect(failing).rejects.toThrow("disk full");
});

it("keeps a group draft's group across project switches, refreshes renames, and clears it on reset", async () => {
  const group = { id: "group-1", name: "Release" };
  configByEnv.set("env", { settings: { ...DEFAULT_SERVER_SETTINGS, threadGroupsEnabled: true } });
  const draft = beginNewChatInGroup({
    environmentId: EnvironmentId.make("env"),
    projectId: ProjectId.make("project"),
    group,
  });
  updateNewChat({ projectId: ProjectId.make("other-project") });
  expect(appAtomRegistry.get(newChatDraftAtom)?.group).toEqual(group);

  shells.current = [{ group: { id: "group-1", name: "Release v2" } }];
  await send();
  expect(enqueueNewChat.mock.calls[0]?.[0].group).toEqual({ id: "group-1", name: "Release v2" });

  configByEnv.set("env", { settings: { ...DEFAULT_SERVER_SETTINGS, threadGroupsEnabled: false } });
  await send();
  expect(enqueueNewChat.mock.calls[1]?.[0].group).toBeUndefined();

  resetNewChat(draft);
  expect(appAtomRegistry.get(newChatDraftAtom)?.group).toBeUndefined();
});
