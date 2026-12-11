import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { expect, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  EventId,
  MessageId,
  NodeId,
  type OrchestrationV2Command,
  type OrchestrationV2RuntimeRequest,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { AgentScope } from "@t3tools/shared/AgentScope";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as TestClock from "effect/testing/TestClock";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ServerSettings from "../serverSettings.ts";
import {
  ThreadWorktreeRestore,
  WorktreeRecreateError,
} from "../workspace/restoreMissingWorktree.ts";
import { CodexProviderCapabilitiesV2 } from "./Adapters/CodexAdapterV2.ts";
import * as CommandReceiptStore from "./CommandReceiptStore.ts";
import * as EventSink from "./EventSink.ts";
import * as LegacyV1ThreadImporter from "./legacy/LegacyV1ThreadImporter.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderReplayHarness from "./testkit/ProviderReplayHarness.ts";
import * as ThreadManagementService from "./ThreadManagementService.ts";

const driver = ProviderDriverKind.make("codex");
const codexInstanceId = ProviderInstanceId.make("codex");
const modelSelection = { instanceId: codexInstanceId, model: "gpt-5.4" };

const makeStubAdapter = (
  instanceId: ProviderInstanceId,
): ProviderAdapter.ProviderAdapterV2["Service"] => ({
  instanceId,
  driver,
  getCapabilities: () => Effect.succeed(CodexProviderCapabilitiesV2),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
  openSession: () => Effect.die("ThreadManagementService test does not execute provider turns"),
});

const makeLayer = (options?: {
  readonly settings?: Parameters<typeof ServerSettings.layerTest>[0];
  readonly adapters?: ReadonlyArray<ProviderAdapter.ProviderAdapterV2["Service"]>;
  readonly worktreeRestore?: Layer.Layer<ThreadWorktreeRestore>;
  readonly agentScope?: Layer.Layer<never>;
  readonly runEffectWorker?: boolean;
}) => {
  const layerDb = SqlitePersistence.layerMemory;
  const layerSettings = ServerSettings.layerTest(options?.settings);
  const layerCore = ProviderReplayHarness.layerWithRegistry(
    { name: "thread-management-test" },
    ProviderAdapterRegistry.layerFromAdapters(
      options?.adapters ?? [makeStubAdapter(codexInstanceId)],
    ),
    {
      databaseLayer: layerDb,
      runEffectWorker: options?.runEffectWorker ?? false,
      ...(options?.settings === undefined ? {} : { settings: options.settings }),
    },
  );
  const layerReceipts = CommandReceiptStore.layer.pipe(Layer.provide(layerDb));
  const layerMgmt =
    options?.worktreeRestore === undefined
      ? Layer.fresh(ThreadManagementService.layer).pipe(
          Layer.provide(Layer.mergeAll(layerCore, layerReceipts, layerSettings)),
        )
      : Layer.fresh(ThreadManagementService.layerWithLegacyImporter).pipe(
          Layer.provide(
            Layer.mergeAll(
              layerCore,
              layerReceipts,
              layerSettings,
              LegacyV1ThreadImporter.layer.pipe(Layer.provide(Layer.mergeAll(layerCore, layerDb))),
              options.worktreeRestore,
            ),
          ),
        );
  const base = Layer.mergeAll(layerCore, layerReceipts, layerSettings, layerMgmt).pipe(
    Layer.provideMerge(NodeCrypto.layer),
  );
  return options?.agentScope === undefined ? base : base.pipe(Layer.provide(options.agentScope));
};

it("stamps authoritative provenance on commands that create threads or messages", () => {
  const command: OrchestrationV2Command = {
    type: "thread.create",
    createdBy: "agent",
    creationSource: "mcp",
    commandId: CommandId.make("command:thread-management:create"),
    threadId: ThreadId.make("thread:thread-management:create"),
    projectId: ProjectId.make("project:thread-management"),
    title: "Thread management",
    modelSelection,
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    linkOrigin: { sessionId: "forged", label: "Somewhere else" },
    delegatedFrom: {
      environmentId: EnvironmentId.make("environment:elsewhere"),
      threadId: ThreadId.make("thread:elsewhere"),
      title: "Somewhere else",
    },
    initialMessage: {
      messageId: MessageId.make("message:thread-management:forged"),
      text: "Forged",
      attachments: [],
    },
    workflowRun: {
      environmentId: EnvironmentId.make("environment:elsewhere"),
      runId: "run-1",
      workflow: "fix",
      step: "write",
    },
  };

  const stamped = ThreadManagementService.withCreationProvenance(command, {
    createdBy: "user",
    creationSource: "web",
  });
  expect(stamped).toMatchObject({ createdBy: "user", creationSource: "web" });
  expect(stamped).not.toHaveProperty("linkOrigin");
  expect(stamped).not.toHaveProperty("delegatedFrom");
  expect(stamped).not.toHaveProperty("initialMessage");
  expect(stamped).not.toHaveProperty("workflowRun");
});

it.effect(
  "refuses continuation dispatch on a project-disabled instance but allows replaying an accepted command",
  () => {
    const projectId = ProjectId.make("project:thread-management:chokepoint");
    const threadId = ThreadId.make("thread:thread-management:chokepoint");
    const instanceId = ProviderInstanceId.make("codex_work");
    const layer = makeLayer({
      adapters: [makeStubAdapter(instanceId)],
      settings: {
        providerInstances: { [instanceId]: { driver: "codex", enabled: true } },
        projectSettingsOverrides: {
          [projectId]: { providerInstances: { [instanceId]: { enabled: false } } },
        },
      },
    });

    return Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const receipts = yield* CommandReceiptStore.CommandReceiptStoreV2;
      const threads = yield* ThreadManagementService.ThreadManagementService;

      yield* orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make("command:chokepoint:create"),
        threadId,
        projectId,
        title: "Chokepoint",
        modelSelection: { instanceId, model: "gpt-5.4" },
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "web",
      });

      const error = yield* Effect.flip(
        threads.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("command:chokepoint:disabled"),
          threadId,
          messageId: MessageId.make("message:chokepoint:disabled"),
          text: "Background task completed.",
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          createdBy: "agent",
          creationSource: "server",
        }),
      );
      expect(error).toBeInstanceOf(
        ThreadManagementService.ThreadManagementProviderInstanceDisabledError,
      );
      expect(error).toMatchObject({ projectId, instanceId });
      expect((yield* orchestrator.getThreadProjection(threadId)).runs).toHaveLength(0);

      const replayCommandId = CommandId.make("command:chokepoint:replay");
      yield* receipts.insertIfAbsent({
        commandId: replayCommandId,
        threadId,
        commandType: "message.dispatch",
        acceptedAt: yield* DateTime.now,
        resultSequence: 1,
        status: "accepted",
        error: null,
      });

      yield* threads.dispatch({
        type: "message.dispatch",
        commandId: replayCommandId,
        threadId,
        messageId: MessageId.make("message:chokepoint:replay"),
        text: "Replay accepted.",
        attachments: [],
        dispatchMode: { type: "queue_after_active" },
        createdBy: "agent",
        creationSource: "server",
      });
    }).pipe(Effect.provide(layer));
  },
);

it.effect.each([
  { label: "fails a send that starts a turn", running: false },
  { label: "still steers a running turn", running: true },
])("sendToThread with an unrecoverable missing worktree $label", ({ running }) => {
  const projectId = ProjectId.make(`project:worktree-gone:${running}`);
  const threadId = ThreadId.make(`thread:worktree-gone:${running}`);
  const layer = makeLayer({
    worktreeRestore: Layer.succeed(ThreadWorktreeRestore, {
      markSetupPending: () => Effect.void,
      pendingSetup: () => Effect.undefined,
      setupDone: () => Effect.void,
      runSetupOnce: (_worktreePath, setup) => setup,
      restoreLeased: () => Effect.void,
      restore: () =>
        Effect.fail(
          new WorktreeRecreateError({
            worktreePath: "/worktrees/gone",
            branch: "t3/gone",
            cause: new Error("branch_checked_out_in_worktree"),
          }),
        ),
    }),
  });

  return Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const eventSink = yield* EventSink.EventSinkV2;
    const threads = yield* ThreadManagementService.ThreadManagementService;

    yield* orchestrator.dispatch({
      type: "thread.create",
      commandId: CommandId.make(`${threadId}:create`),
      threadId,
      projectId,
      title: "Missing worktree",
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: "t3/gone",
      worktreePath: "/worktrees/gone",
      createdBy: "user",
      creationSource: "web",
    });

    if (running) {
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make(`${threadId}:first`),
        threadId,
        messageId: MessageId.make(`${threadId}:first`),
        text: "Running turn",
        attachments: [],
        dispatchMode: { type: "start_immediately" },
        createdBy: "user",
        creationSource: "web",
      });
      const projection = yield* orchestrator.getThreadProjection(threadId);
      const run = projection.runs[0]!;
      const now = yield* DateTime.now;
      const providerThreadId = run.providerThreadId ?? ProviderThreadId.make(`${threadId}:pt`);
      yield* eventSink.write({
        events: [
          {
            id: EventId.make(`${threadId}:run-running`),
            type: "run.updated",
            threadId,
            runId: run.id,
            occurredAt: now,
            payload: { ...run, status: "running", startedAt: now },
          },
          {
            id: EventId.make(`${threadId}:turn-running`),
            type: "provider-turn.updated",
            threadId,
            runId: run.id,
            occurredAt: now,
            payload: {
              id: ProviderTurnId.make(`${threadId}:turn`),
              providerThreadId,
              nodeId: run.rootNodeId!,
              runAttemptId: run.activeAttemptId,
              nativeTurnRef: null,
              ordinal: 1,
              status: "running",
              startedAt: now,
              completedAt: null,
            },
          },
        ],
      });
    }

    const result = yield* Effect.result(
      threads.sendToThread({
        projectId,
        threadId,
        commandId: CommandId.make(`${threadId}:send`),
        messageId: MessageId.make(`${threadId}:send`),
        text: "Reply with ok.",
        attachments: [],
        mode: "auto",
        createdBy: "agent",
        creationSource: "mcp",
      }),
    );

    if (running) {
      expect(result._tag).toBe("Success");
    } else {
      expect(result._tag).toBe("Failure");
      if (result._tag === "Failure") {
        expect(result.failure._tag).toBe("ThreadManagementWorktreeRestoreError");
      }
    }
  }).pipe(Effect.provide(layer));
});

it.effect(
  "waitForThread waits past an ended run for delegated work, not for an independent queued message",
  () => {
    const projectId = ProjectId.make("project:thread-management:wait");
    const parentId = ThreadId.make("thread:thread-management:wait-parent");
    const layer = makeLayer();

    return Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const eventSink = yield* EventSink.EventSinkV2;
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const now = yield* DateTime.now;

      yield* orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make("wait:parent:create"),
        threadId: parentId,
        projectId,
        title: "Parent",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "web",
      });
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("wait:parent:first"),
        threadId: parentId,
        messageId: MessageId.make("wait:parent:first"),
        text: "Delegate work",
        attachments: [],
        dispatchMode: { type: "start_immediately" },
        createdBy: "user",
        creationSource: "web",
      });
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("wait:parent:queued"),
        threadId: parentId,
        messageId: MessageId.make("wait:parent:queued"),
        text: "Independent queued send",
        attachments: [],
        dispatchMode: { type: "queue_after_active" },
        createdBy: "user",
        creationSource: "web",
      });
      const firstRun = (yield* orchestrator.getThreadProjection(parentId)).runs[0]!;

      yield* orchestrator.dispatch({
        type: "delegated_task.request",
        commandId: CommandId.make("wait:delegate"),
        parentThreadId: parentId,
        parentRunId: firstRun.id,
        parentNodeId: firstRun.rootNodeId!,
        task: "Do child work",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        completionWake: "always",
        createdBy: "agent",
        creationSource: "mcp",
      });
      const parentAfterDelegate = yield* orchestrator.getThreadProjection(parentId);
      const subagent = parentAfterDelegate.subagents[0]!;
      const childId = subagent.childThreadId!;

      // Parent's first run completes while its delegated child is still running.
      yield* eventSink.write({
        events: [
          {
            id: EventId.make("wait:parent:run1-complete"),
            type: "run.updated",
            threadId: parentId,
            runId: firstRun.id,
            occurredAt: now,
            payload: { ...firstRun, status: "completed", startedAt: now, completedAt: now },
          },
        ],
      });

      // Waiting with untilDelegatedWorkSettled stays open while the child is still running.
      const waiter = yield* threads
        .waitForThread({
          projectId,
          threadId: parentId,
          runId: firstRun.id,
          untilDelegatedWorkSettled: true,
          timeoutMs: 60_000,
        })
        .pipe(Effect.forkChild);
      yield* TestClock.adjust("50 millis");
      expect(waiter.pollUnsafe()).toBeUndefined();

      // Completing the delegated child (without finishing the unrelated queued run) resolves the wait.
      const childRun = (yield* orchestrator.getThreadProjection(childId)).runs[0]!;
      yield* eventSink.write({
        events: [
          {
            id: EventId.make("wait:child:complete"),
            type: "run.updated",
            threadId: childId,
            runId: childRun.id,
            occurredAt: now,
            payload: { ...childRun, status: "completed", completedAt: now },
          },
          {
            id: EventId.make("wait:task:complete"),
            type: "subagent.updated",
            threadId: parentId,
            runId: firstRun.id,
            occurredAt: now,
            payload: {
              ...subagent,
              status: "completed",
              result: "Done",
              completedAt: now,
              updatedAt: now,
            },
          },
        ],
      });
      yield* orchestrator.dispatch({
        type: "delegated_task.completion-delivery.dispose",
        commandId: CommandId.make("wait:task:dispose"),
        parentThreadId: parentId,
        taskId: subagent.id,
      });

      const waited = yield* Fiber.join(waiter);
      expect(waited.run?.id).toBe(firstRun.id);
      expect(waited.run?.status).toBe("completed");
    }).pipe(Effect.provide(layer));
  },
);

it.effect(
  "waitForThread reports question changes and holds a finished run until its message question resolves",
  () => {
    const projectId = ProjectId.make("project:thread-management:questions");
    const threadId = ThreadId.make("thread:thread-management:questions");
    const requestId = RuntimeRequestId.make("request:thread-management:question");
    const layer = makeLayer();

    return Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const eventSink = yield* EventSink.EventSinkV2;
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const now = yield* DateTime.now;

      yield* orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make("questions:create"),
        threadId,
        projectId,
        title: "Questions",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "web",
      });
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("questions:run1"),
        threadId,
        messageId: MessageId.make("questions:run1"),
        text: "Ask if unsure",
        attachments: [],
        dispatchMode: { type: "start_immediately" },
        createdBy: "user",
        creationSource: "web",
      });
      const firstRun = (yield* orchestrator.getThreadProjection(threadId)).runs[0]!;
      const nodeId = firstRun.rootNodeId!;
      const providerTurnId = ProviderTurnId.make("provider-turn:questions");
      const baseRequest: OrchestrationV2RuntimeRequest = {
        id: requestId,
        nodeId,
        providerTurnId,
        nativeRequestRef: null,
        kind: "user_input",
        status: "pending",
        responseCapability: {
          type: "live",
          providerSessionId: ProviderSessionId.make("provider-session:questions"),
        },
        createdAt: now,
        resolvedAt: null,
      };

      const waiting = yield* threads
        .waitForThread({
          projectId,
          threadId,
          runId: firstRun.id,
          timeoutMs: 60_000,
          watchQuestions: true,
          knownQuestionIds: [],
        })
        .pipe(Effect.forkChild);
      yield* TestClock.adjust("50 millis");
      expect(waiting.pollUnsafe()).toBeUndefined();

      yield* eventSink.write({
        events: [
          {
            id: EventId.make("questions:req-live"),
            type: "runtime-request.updated",
            threadId,
            runId: firstRun.id,
            occurredAt: now,
            payload: baseRequest,
          },
        ],
      });
      expect(yield* Fiber.join(waiting)).toMatchObject({
        timedOut: false,
        pendingQuestions: [{ id: requestId, responseMode: "live" }],
      });

      yield* eventSink.write({
        events: [
          {
            id: EventId.make("questions:run-complete"),
            type: "run.updated",
            threadId,
            runId: firstRun.id,
            occurredAt: now,
            payload: { ...firstRun, status: "completed", startedAt: now, completedAt: now },
          },
          {
            id: EventId.make("questions:req-message"),
            type: "runtime-request.updated",
            threadId,
            runId: firstRun.id,
            occurredAt: now,
            payload: { ...baseRequest, responseCapability: { type: "message" } },
          },
        ],
      });

      const held = yield* threads
        .waitForThread({
          projectId,
          threadId,
          runId: firstRun.id,
          timeoutMs: 50,
          watchQuestions: true,
          knownQuestionIds: [requestId],
        })
        .pipe(Effect.forkChild);
      yield* TestClock.adjust("50 millis");
      expect(yield* Fiber.join(held)).toMatchObject({
        timedOut: true,
        pendingQuestions: [{ id: requestId, responseMode: "message" }],
      });

      const answered = yield* threads
        .waitForThread({
          projectId,
          threadId,
          runId: firstRun.id,
          timeoutMs: 60_000,
          watchQuestions: true,
          knownQuestionIds: [requestId],
        })
        .pipe(Effect.forkChild);
      yield* TestClock.adjust("10 millis");
      yield* eventSink.write({
        events: [
          {
            id: EventId.make("questions:req-resolved"),
            type: "runtime-request.updated",
            threadId,
            runId: firstRun.id,
            occurredAt: now,
            payload: {
              ...baseRequest,
              responseCapability: { type: "message" },
              status: "resolved",
              resolvedAt: now,
            },
          },
        ],
      });
      expect(yield* Fiber.join(answered)).toMatchObject({
        timedOut: false,
        pendingQuestions: [],
        run: { id: firstRun.id, status: "completed" },
      });

      // A pending question from an unrelated later run is filtered out, while an async-answer
      // to firstRun's own question attributes that answering run back to firstRun.
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("questions:unrelated"),
        threadId,
        messageId: MessageId.make("questions:unrelated"),
        text: "Unrelated later message",
        attachments: [],
        dispatchMode: { type: "start_immediately" },
        createdBy: "user",
        creationSource: "web",
      });
      const afterUnrelated = yield* orchestrator.getThreadProjection(threadId);
      const unrelatedRun = afterUnrelated.runs[1]!;
      const otherRequestId = RuntimeRequestId.make("request:thread-management:other-question");
      yield* eventSink.write({
        events: [
          {
            id: EventId.make("questions:run1-item"),
            type: "turn-item.updated",
            threadId,
            runId: firstRun.id,
            occurredAt: now,
            payload: {
              id: TurnItemId.make("item:questions:run1-ask"),
              threadId,
              runId: firstRun.id,
              nodeId,
              providerThreadId: ProviderThreadId.make("provider-thread:questions"),
              providerTurnId,
              nativeItemRef: null,
              parentItemId: null,
              ordinal: 10,
              status: "completed",
              title: "Question",
              startedAt: now,
              completedAt: now,
              updatedAt: now,
              type: "user_input_request",
              requestId,
              questions: [],
            },
          },
          {
            id: EventId.make("questions:other-req"),
            type: "runtime-request.updated",
            threadId,
            runId: unrelatedRun.id,
            occurredAt: now,
            payload: {
              ...baseRequest,
              id: otherRequestId,
              nodeId: unrelatedRun.rootNodeId!,
              responseCapability: { type: "message" },
            },
          },
          {
            id: EventId.make("questions:unrelated-complete"),
            type: "run.updated",
            threadId,
            runId: unrelatedRun.id,
            occurredAt: now,
            payload: { ...unrelatedRun, status: "completed", startedAt: now, completedAt: now },
          },
        ],
      });

      expect(
        yield* threads.waitForThread({
          projectId,
          threadId,
          runId: firstRun.id,
          untilDelegatedWorkSettled: true,
          timeoutMs: 50,
          watchQuestions: true,
        }),
      ).toMatchObject({
        timedOut: false,
        pendingQuestions: [],
        run: { id: firstRun.id, status: "completed" },
      });

      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("questions:answer"),
        threadId,
        messageId: MessageId.make(`async-answer:${requestId}`),
        text: "Answer to firstRun",
        attachments: [],
        dispatchMode: { type: "start_immediately" },
        createdBy: "user",
        creationSource: "web",
      });
      const answerRun = (yield* orchestrator.getThreadProjection(threadId)).runs[2]!;
      yield* eventSink.write({
        events: [
          {
            id: EventId.make("questions:answer-complete"),
            type: "run.updated",
            threadId,
            runId: answerRun.id,
            occurredAt: now,
            payload: { ...answerRun, status: "completed", startedAt: now, completedAt: now },
          },
        ],
      });
      expect(
        yield* threads.waitForThread({
          projectId,
          threadId,
          runId: firstRun.id,
          untilDelegatedWorkSettled: true,
          timeoutMs: 50,
          watchQuestions: true,
        }),
      ).toMatchObject({
        timedOut: false,
        pendingQuestions: [],
        resultRun: { id: answerRun.id, status: "completed" },
      });

      // With no run selected and no runs on the thread, waitForThread returns run: null
      // while still listing pending questions.
      const emptyThreadId = ThreadId.make("thread:thread-management:no-run-questions");
      const orphanNodeId = NodeId.make("node:thread-management:no-run-question");
      const orphanRequestId = RuntimeRequestId.make("request:thread-management:no-run-question");
      yield* orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make("questions:empty:create"),
        threadId: emptyThreadId,
        projectId,
        title: "Empty questions",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "web",
      });
      yield* eventSink.write({
        events: [
          {
            id: EventId.make("questions:empty:req"),
            type: "runtime-request.updated",
            threadId: emptyThreadId,
            occurredAt: now,
            payload: {
              ...baseRequest,
              id: orphanRequestId,
              nodeId: orphanNodeId,
              responseCapability: { type: "message" },
            },
          },
        ],
      });
      expect(
        yield* threads.waitForThread({
          projectId,
          threadId: emptyThreadId,
          timeoutMs: 1,
          watchQuestions: true,
        }),
      ).toMatchObject({
        run: null,
        pendingQuestions: [{ id: orphanRequestId, responseMode: "message" }],
      });
    }).pipe(Effect.provide(layer));
  },
);

it.effect("forceStopThread refuses once a newer run has started without killing anything", () => {
  const projectId = ProjectId.make("project:thread-management:force-stop");
  const threadId = ThreadId.make("thread:thread-management:force-stop");
  let killed = false;
  const layer = makeLayer({
    agentScope: Layer.succeed(AgentScope, {
      ...AgentScope.defaultValue(),
      kill: () => Effect.sync(() => (killed = true)),
    }),
  });

  return Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const eventSink = yield* EventSink.EventSinkV2;
    const threads = yield* ThreadManagementService.ThreadManagementService;
    const now = yield* DateTime.now;

    yield* orchestrator.dispatch({
      type: "thread.create",
      commandId: CommandId.make("force-stop:create"),
      threadId,
      projectId,
      title: "Force stop",
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
    });
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make("force-stop:run1"),
      threadId,
      messageId: MessageId.make("force-stop:run1"),
      text: "First run",
      attachments: [],
      dispatchMode: { type: "start_immediately" },
      createdBy: "user",
      creationSource: "web",
    });
    const run1 = (yield* orchestrator.getThreadProjection(threadId)).runs[0]!;
    yield* eventSink.write({
      events: [
        {
          id: EventId.make("force-stop:run1-done"),
          type: "run.updated",
          threadId,
          runId: run1.id,
          occurredAt: now,
          payload: { ...run1, status: "completed", completedAt: now },
        },
      ],
    });
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make("force-stop:run2"),
      threadId,
      messageId: MessageId.make("force-stop:run2"),
      text: "Newer run",
      attachments: [],
      dispatchMode: { type: "start_immediately" },
      createdBy: "user",
      creationSource: "web",
    });

    const error = yield* Effect.flip(threads.forceStopThread({ threadId, runId: run1.id }));
    expect(error.reason).toBe("superseded");
    expect(killed).toBe(false);
  }).pipe(Effect.provide(layer));
});

it.effect(
  "waitForThread holds delegated work for a waiting secret card on the kept run, not on an earlier run",
  () => {
    const projectId = ProjectId.make("project:thread-management:secret-wait");
    const threadId = ThreadId.make("thread:thread-management:secret-wait");
    const layer = makeLayer();

    return Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const eventSink = yield* EventSink.EventSinkV2;
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const now = yield* DateTime.now;

      yield* orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make("secret-wait:create"),
        threadId,
        projectId,
        title: "Secret wait",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "web",
      });
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("secret-wait:run1"),
        threadId,
        messageId: MessageId.make("secret-wait:run1"),
        text: "Earlier run",
        attachments: [],
        dispatchMode: { type: "start_immediately" },
        createdBy: "user",
        creationSource: "web",
      });
      const run1 = (yield* orchestrator.getThreadProjection(threadId)).runs[0]!;
      yield* orchestrator.dispatch({
        type: "secret_request.record",
        commandId: CommandId.make("secret-wait:run1-card-open"),
        threadId,
        runId: run1.id,
        nodeId: run1.rootNodeId!,
        turnItemId: TurnItemId.make("turn-item:secret-wait:run1"),
        label: "Old key",
        reason: "From earlier run",
        secretStatus: "pending",
      });
      yield* eventSink.write({
        events: [
          {
            id: EventId.make("secret-wait:run1-done"),
            type: "run.updated",
            threadId,
            runId: run1.id,
            occurredAt: now,
            payload: { ...run1, status: "completed", startedAt: now, completedAt: now },
          },
        ],
      });
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("secret-wait:run2"),
        threadId,
        messageId: MessageId.make("secret-wait:run2"),
        text: "Watched run",
        attachments: [],
        dispatchMode: { type: "start_immediately" },
        createdBy: "user",
        creationSource: "web",
      });
      const run2 = (yield* orchestrator.getThreadProjection(threadId)).runs[1]!;
      const run2CardId = TurnItemId.make("turn-item:secret-wait:run2");
      yield* orchestrator.dispatch({
        type: "secret_request.record",
        commandId: CommandId.make("secret-wait:run2-card-open"),
        threadId,
        runId: run2.id,
        nodeId: run2.rootNodeId!,
        turnItemId: run2CardId,
        label: "API key",
        reason: "Needed for deploy",
        secretStatus: "pending",
      });
      yield* eventSink.write({
        events: [
          {
            id: EventId.make("secret-wait:run2-done"),
            type: "run.updated",
            threadId,
            runId: run2.id,
            occurredAt: now,
            payload: { ...run2, status: "completed", startedAt: now, completedAt: now },
          },
        ],
      });

      const held = yield* threads
        .waitForThread({
          projectId,
          threadId,
          runId: run2.id,
          untilDelegatedWorkSettled: true,
          timeoutMs: 50,
        })
        .pipe(Effect.forkChild);
      yield* TestClock.adjust("50 millis");
      expect(yield* Fiber.join(held)).toMatchObject({ timedOut: true });

      yield* orchestrator.dispatch({
        type: "secret_request.record",
        commandId: CommandId.make("secret-wait:run2-card-saved"),
        threadId,
        runId: run2.id,
        nodeId: run2.rootNodeId!,
        turnItemId: run2CardId,
        label: "API key",
        reason: "Needed for deploy",
        secretStatus: "saved",
      });

      const settled = yield* threads
        .waitForThread({
          projectId,
          threadId,
          runId: run2.id,
          untilDelegatedWorkSettled: true,
          timeoutMs: 50,
        })
        .pipe(Effect.forkChild);
      yield* TestClock.adjust("50 millis");
      expect(yield* Fiber.join(settled)).toMatchObject({
        timedOut: false,
        resultRun: { id: run2.id, status: "completed" },
      });
    }).pipe(Effect.provide(layer));
  },
);
it.effect.each([
  {
    name: "keeps the thread open after a steer read once settle was requested",
    status: "completed" as const,
    completedOffsetMs: 30_000,
    settles: false,
  },
  {
    name: "settles after an earlier steer whose completion predates the settle request",
    status: "completed" as const,
    completedOffsetMs: -30_000,
    settles: true,
  },
  {
    name: "settles when a steer after the settle request was cancelled instead of read",
    status: "cancelled" as const,
    completedOffsetMs: 30_000,
    settles: true,
  },
])("settleAfterRun $name", ({ status, completedOffsetMs, settles }) => {
  const projectId = ProjectId.make("project:thread-management:settle-after-steer");
  const threadId = ThreadId.make("thread:thread-management:settle-after-steer");
  const layer = makeLayer();

  return Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const eventSink = yield* EventSink.EventSinkV2;
    const threads = yield* ThreadManagementService.ThreadManagementService;

    yield* TestClock.adjust(Duration.millis(60_000));
    const requestedAt = yield* DateTime.now;
    const completedAt = DateTime.makeUnsafe(
      DateTime.toEpochMillis(requestedAt) + completedOffsetMs,
    );

    yield* orchestrator.dispatch({
      type: "thread.create",
      commandId: CommandId.make("settle-steer:create"),
      threadId,
      projectId,
      title: "Settle steer",
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
    });
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make("settle-steer:run1"),
      threadId,
      messageId: MessageId.make("settle-steer:run1"),
      text: "Original",
      attachments: [],
      dispatchMode: { type: "start_immediately" },
      createdBy: "user",
      creationSource: "web",
    });
    const projection = yield* orchestrator.getThreadProjection(threadId);
    const run1 = projection.runs[0]!;
    const originalItem = projection.turnItems.find(
      (item): item is Extract<typeof item, { readonly type: "user_message" }> =>
        item.type === "user_message",
    )!;
    yield* eventSink.write({
      events: [
        {
          id: EventId.make("settle-steer:steer-item"),
          type: "turn-item.updated",
          threadId,
          runId: run1.id,
          occurredAt: completedAt,
          payload: {
            ...originalItem,
            id: `${originalItem.id}:steer` as typeof originalItem.id,
            messageId: MessageId.make("settle-steer:steer-msg"),
            ordinal: originalItem.ordinal + 1,
            text: "Steered",
            inputIntent: "steer",
            status,
            startedAt: completedAt,
            completedAt,
          },
        },
        {
          id: EventId.make("settle-steer:run1-done"),
          type: "run.updated",
          threadId,
          runId: run1.id,
          occurredAt: requestedAt,
          payload: {
            ...run1,
            status: "completed",
            startedAt: requestedAt,
            completedAt: requestedAt,
          },
        },
      ],
    });

    yield* threads.settleAfterRun({ projectId, threadId, runId: run1.id });
    const after = yield* orchestrator.getThreadProjection(threadId);
    expect(after.thread.settledAt !== null).toBe(settles);
  }).pipe(Effect.provide(layer));
});
