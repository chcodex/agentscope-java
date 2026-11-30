/*
 * Copyright 2024-2026 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.agentscope.durable.agentscope;

import com.fasterxml.jackson.databind.JsonNode;
import io.agentscope.core.ReActAgent;
import io.agentscope.core.agent.AgentExecutionHost;
import io.agentscope.core.agent.RunOutcome;
import io.agentscope.core.agent.RuntimeContext;
import io.agentscope.core.event.AgentEvent;
import io.agentscope.core.event.ConfirmResult;
import io.agentscope.core.journal.JournalProjection;
import io.agentscope.core.journal.ModelInvocation;
import io.agentscope.core.journal.ThreadInteractions;
import io.agentscope.core.journal.ThreadJournal;
import io.agentscope.core.journal.ThreadJournalStore;
import io.agentscope.core.journal.ThreadRecovery;
import io.agentscope.core.message.ContentBlock;
import io.agentscope.core.message.GenerateReason;
import io.agentscope.core.message.Msg;
import io.agentscope.core.message.ToolCallState;
import io.agentscope.core.message.ToolExecutionDetails;
import io.agentscope.core.message.ToolResultBlock;
import io.agentscope.core.message.ToolResultMessage;
import io.agentscope.core.message.ToolResultState;
import io.agentscope.core.message.ToolUseBlock;
import io.agentscope.core.message.UserMessage;
import io.agentscope.core.model.ExecutionConfig;
import io.agentscope.core.state.AgentState;
import io.agentscope.core.tool.ToolBase;
import io.agentscope.core.tool.ToolCallParam;
import io.agentscope.core.tool.Toolkit;
import io.agentscope.core.util.JsonUtils;
import io.agentscope.core.util.MessageUtils;
import io.agentscope.durable.DurableException;
import io.agentscope.durable.DurableJson;
import io.agentscope.durable.DurableMessages.ToolResponse;
import io.agentscope.durable.DurableTypes.Commit;
import io.agentscope.durable.DurableTypes.EventInput;
import io.agentscope.durable.DurableTypes.Frame;
import io.agentscope.durable.DurableTypes.LiveEventInput;
import io.agentscope.durable.DurableTypes.Signal;
import io.agentscope.durable.DurableTypes.ThreadSpec;
import io.agentscope.durable.DurableTypes.TurnStatus;
import io.agentscope.durable.DurableTypes.WaitCondition;
import io.agentscope.durable.HarnessAdapter;
import io.agentscope.durable.HarnessContext;
import io.agentscope.durable.ModelExecutions;
import io.agentscope.durable.ToolBinding;
import io.agentscope.durable.TransactionalSessionBackend;
import io.agentscope.durable.codec.agentscope.AgentScopeCheckpointCodec;
import io.agentscope.durable.codec.agentscope.DurableEventSchemas;
import io.agentscope.harness.agent.HarnessAgent;
import io.agentscope.harness.agent.middleware.MemoryFlushMiddleware;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Embeds the native AgentScope loop. Factories return a fresh Agent builder; the adapter installs
 * invocation-scoped persistence before building the Agent. Register externally executed tools as
 * schema-only tools; native permission checks still turn first.
 */
public final class AgentScopeAdapter implements HarnessAdapter {

    public record Binding(
            ThreadSpec definition, RuntimeContext context, DurableWorkspaceStore workspace) {}

    private record InvocationBinding(Binding binding, ThreadJournalStore journalStore) {}

    private interface NativeAgent extends AutoCloseable {
        ThreadJournal log(RuntimeContext context);

        Flux<AgentEvent> stream(List<Msg> input, RuntimeContext context);

        @Override
        void close();
    }

    private final Function<InvocationBinding, NativeAgent> factory;
    private final Map<String, String> executors;
    private final Map<String, ToolBinding> bindings;
    private final QueuedModelRequest.Publisher publisher;
    private final ModelExecutions modelExecutions;
    private final String modelRoute;
    private final Duration replyTimeout;
    private final AgentScopeToolHooks toolHooks;
    private final InterruptedRunHandler interruptedRunHandler;
    private final Set<String> resultMetadataKeys;

    private AgentScopeAdapter(
            Function<InvocationBinding, NativeAgent> factory,
            Map<String, String> executors,
            Map<String, ToolBinding> bindings) {
        this(
                factory,
                executors,
                bindings,
                null,
                null,
                null,
                ExecutionConfig.MODEL_DEFAULTS.getTimeout(),
                AgentScopeToolHooks.NONE,
                InterruptedRunHandler.RESUME,
                Set.of());
    }

    private AgentScopeAdapter(
            Function<InvocationBinding, NativeAgent> factory,
            Map<String, String> executors,
            Map<String, ToolBinding> bindings,
            QueuedModelRequest.Publisher publisher,
            ModelExecutions modelExecutions,
            String modelRoute,
            Duration replyTimeout,
            AgentScopeToolHooks toolHooks,
            InterruptedRunHandler interruptedRunHandler,
            Set<String> resultMetadataKeys) {
        this.replyTimeout = replyTimeout;
        this.publisher = publisher;
        this.modelExecutions = modelExecutions;
        this.modelRoute = modelRoute;
        this.factory = factory;
        this.executors = Map.copyOf(executors);
        this.bindings = Map.copyOf(bindings);
        this.toolHooks = Objects.requireNonNull(toolHooks);
        this.interruptedRunHandler = Objects.requireNonNull(interruptedRunHandler);
        this.resultMetadataKeys = Set.copyOf(resultMetadataKeys);
    }

    /** Configure durable tool hooks for this adapter's pinned Harness definition. */
    public AgentScopeAdapter withToolHooks(AgentScopeToolHooks hooks) {
        return new AgentScopeAdapter(
                factory,
                executors,
                bindings,
                publisher,
                modelExecutions,
                modelRoute,
                replyTimeout,
                hooks,
                interruptedRunHandler,
                resultMetadataKeys);
    }

    /** Dispatch reasoning model calls to a durable message queue. */
    public AgentScopeAdapter withQueuedModel(QueuedModelRequest.Publisher publisher) {
        return withQueuedModel(publisher, ExecutionConfig.MODEL_DEFAULTS.getTimeout());
    }

    /** Maximum time after broker acceptance to wait for missing frames, across owners. */
    public AgentScopeAdapter withQueuedModel(
            QueuedModelRequest.Publisher publisher, Duration replyTimeout) {
        if (replyTimeout.toMillis() < 1)
            throw new IllegalArgumentException("Model reply timeout must be positive");
        return new AgentScopeAdapter(
                factory,
                executors,
                bindings,
                Objects.requireNonNull(publisher),
                null,
                null,
                replyTimeout,
                toolHooks,
                interruptedRunHandler,
                resultMetadataKeys);
    }

    /** Hand off reasoning to a lease-based Model Worker. */
    public AgentScopeAdapter withModelExecutions(ModelExecutions executions, String route) {
        return withModelExecutions(executions, route, ExecutionConfig.MODEL_DEFAULTS.getTimeout());
    }

    public AgentScopeAdapter withModelExecutions(
            ModelExecutions executions, String route, Duration replyTimeout) {
        if (replyTimeout.toMillis() < 1)
            throw new IllegalArgumentException("Model reply timeout must be positive");
        return new AgentScopeAdapter(
                factory,
                executors,
                bindings,
                null,
                Objects.requireNonNull(executions),
                DurableJson.text(route, "model route"),
                replyTimeout,
                toolHooks,
                interruptedRunHandler,
                resultMetadataKeys);
    }

    /**
     * Publishes the listed {@code AgentResultEvent} metadata keys as one {@code x.result_metadata}
     * public event per Run. Middleware attach result-level values to the event, which the
     * Msg-only native journal does not persist; replaying that event keeps them available after a
     * reconnect or restart. Keys outside this list never enter the journal.
     */
    public AgentScopeAdapter withResultMetadataKeys(String... keys) {
        var selected = new LinkedHashSet<String>();
        for (String key : keys) {
            if (key != null && !key.isBlank()) selected.add(key);
        }
        return new AgentScopeAdapter(
                factory,
                executors,
                bindings,
                publisher,
                modelExecutions,
                modelRoute,
                replyTimeout,
                toolHooks,
                interruptedRunHandler,
                selected);
    }

    /** Registers schemas from the same immutable definitions used by the remote worker. */
    public static AgentScopeAdapter forReAct(
            Function<Binding, ReActAgent.Builder> factory, Collection<ToolBinding> tools) {
        return forReAct(factory, tools, InterruptedRunHandler.RESUME);
    }

    public static AgentScopeAdapter forReAct(
            Function<Binding, ReActAgent.Builder> factory,
            Collection<ToolBinding> tools,
            InterruptedRunHandler interruptedRunHandler) {
        var frozen = ToolBinding.catalog(tools);
        return createReAct(
                factory, ToolBinding.routes(frozen.values()), frozen, interruptedRunHandler);
    }

    public static AgentScopeAdapter forHarness(
            Function<Binding, HarnessAgent.Builder> factory, Collection<ToolBinding> tools) {
        return forHarness(factory, tools, InterruptedRunHandler.RESUME);
    }

    public static AgentScopeAdapter forHarness(
            Function<Binding, HarnessAgent.Builder> factory,
            Collection<ToolBinding> tools,
            InterruptedRunHandler interruptedRunHandler) {
        var frozen = ToolBinding.catalog(tools);
        return createHarness(
                factory, ToolBinding.routes(frozen.values()), frozen, interruptedRunHandler);
    }

    public static AgentScopeAdapter forReAct(
            Function<Binding, ReActAgent.Builder> factory, Map<String, String> executors) {
        return forReAct(factory, executors, InterruptedRunHandler.RESUME);
    }

    public static AgentScopeAdapter forReAct(
            Function<Binding, ReActAgent.Builder> factory,
            Map<String, String> executors,
            InterruptedRunHandler interruptedRunHandler) {
        return createReAct(factory, executors, Map.of(), interruptedRunHandler);
    }

    private static AgentScopeAdapter createReAct(
            Function<Binding, ReActAgent.Builder> factory,
            Map<String, String> executors,
            Map<String, ToolBinding> bindings,
            InterruptedRunHandler interruptedRunHandler) {
        Objects.requireNonNull(factory);
        return new AgentScopeAdapter(
                invocation -> {
                    var builder =
                            Objects.requireNonNull(
                                    factory.apply(invocation.binding()),
                                    "ReAct factory returned null builder");
                    var agent =
                            builder.journalEnabled(true)
                                    .threadJournalStore(invocation.journalStore())
                                    .build();
                    try {
                        AgentScopeToolExecutor.registerSchemas(
                                agent.getToolkit(), bindings.values());
                        route(agent.getToolkit(), executors.keySet());
                    } catch (RuntimeException error) {
                        agent.close();
                        throw error;
                    }
                    return new NativeAgent() {
                        public ThreadJournal log(RuntimeContext context) {
                            return agent.threadJournal(context);
                        }

                        public Flux<AgentEvent> stream(List<Msg> input, RuntimeContext context) {
                            return agent.streamEvents(input, context);
                        }

                        public void close() {
                            agent.close();
                        }
                    };
                },
                executors,
                bindings,
                null,
                null,
                null,
                ExecutionConfig.MODEL_DEFAULTS.getTimeout(),
                AgentScopeToolHooks.NONE,
                interruptedRunHandler,
                Set.of());
    }

    public static AgentScopeAdapter forHarness(
            Function<Binding, HarnessAgent.Builder> factory, Map<String, String> executors) {
        return forHarness(factory, executors, InterruptedRunHandler.RESUME);
    }

    public static AgentScopeAdapter forHarness(
            Function<Binding, HarnessAgent.Builder> factory,
            Map<String, String> executors,
            InterruptedRunHandler interruptedRunHandler) {
        return createHarness(factory, executors, Map.of(), interruptedRunHandler);
    }

    private static AgentScopeAdapter createHarness(
            Function<Binding, HarnessAgent.Builder> factory,
            Map<String, String> executors,
            Map<String, ToolBinding> bindings,
            InterruptedRunHandler interruptedRunHandler) {
        Objects.requireNonNull(factory);
        return new AgentScopeAdapter(
                invocation -> {
                    var binding = invocation.binding();
                    // Harness memory work, when the application enables it, must finish inside
                    // the recoverable native phase.
                    binding.context().put(MemoryFlushMiddleware.INLINE_CONTEXT_KEY, true);
                    var builder =
                            Objects.requireNonNull(
                                    factory.apply(binding),
                                    "Harness factory returned null builder");
                    var agent =
                            builder.journalEnabled(true)
                                    .threadJournalStore(invocation.journalStore())
                                    .build();
                    try {
                        AgentScopeToolExecutor.registerSchemas(
                                agent.getToolkit(), bindings.values());
                        route(agent.getToolkit(), executors.keySet());
                    } catch (RuntimeException error) {
                        agent.close();
                        throw error;
                    }
                    return new NativeAgent() {
                        public ThreadJournal log(RuntimeContext context) {
                            return agent.threadJournal(context);
                        }

                        public Flux<AgentEvent> stream(List<Msg> input, RuntimeContext context) {
                            return agent.streamEvents(input, context);
                        }

                        public void close() {
                            agent.close();
                        }
                    };
                },
                executors,
                bindings,
                null,
                null,
                null,
                ExecutionConfig.MODEL_DEFAULTS.getTimeout(),
                AgentScopeToolHooks.NONE,
                interruptedRunHandler,
                Set.of());
    }

    private static void route(Toolkit toolkit, Set<String> names) {
        for (var name : names) {
            var tool = toolkit.getTool(name);
            if (tool == null)
                throw new DurableException(
                        DurableException.Code.INCOMPATIBLE,
                        "Missing schema for routed tool: " + name);
            if (toolkit.isExternalTool(name)) continue;
            toolkit.replaceAgentTool(
                    new ToolBase(
                            ToolBase.builder()
                                    .name(tool.getName())
                                    .description(tool.getDescription())
                                    .inputSchema(tool.getParameters())
                                    .externalTool(true)
                                    .readOnly(tool.isReadOnly())
                                    .returnDirect(tool.isReturnDirect())
                                    .concurrencySafe(true)) {
                        @Override
                        public Boolean getStrict() {
                            return tool.getStrict();
                        }

                        @Override
                        public Boolean getDeferLoading() {
                            return tool.getDeferLoading();
                        }

                        @Override
                        public Mono<ToolResultBlock> callAsync(ToolCallParam param) {
                            return Mono.just(ToolResultBlock.suspended(param.getToolUseBlock()));
                        }

                        @Override
                        public Map<String, Object> getOutputSchema() {
                            return tool.getOutputSchema();
                        }
                    });
        }
    }

    @Override
    public Capabilities capabilities() {
        return new Capabilities(
                AgentScopeCheckpointCodec.STATE_VERSION,
                RecoveryBoundary.TOOL_BOUNDARY,
                EventDelivery.DELTA,
                true,
                List.of("text", "image", "audio", "video"));
    }

    @Override
    public void execute(HarnessContext context) {
        if (pauseIfRequested(context)) return;
        if (context.draining()) return;
        var log = new BackendThreadJournal(context, executors, bindings);
        if (declineInterruptedRun(context, log)) return;
        var turnId = context.lease().turnId();
        if (log.hasUnsettledNativeTools(turnId)) {
            var projection = JournalProjection.read(log);
            if (escalateUnknownOutcomes(context, log, turnId, projection)) return;
            if (resolveNativeToolOutcomes(context, log, projection) == null) return;
        }
        var hooks =
                new ToolHookJournal(
                        toolHooks, context.frame().definition(), context.lease().turnId(), log);
        var host =
                new AgentScopeExecutionHost(
                        context, log, publisher, modelExecutions, modelRoute, replyTimeout, hooks);
        if (host.pending()) host.restoreEntry();
        else if (completeInvocation(context, log)) return;
        var frame = context.frame();
        var input = new ArrayList<Msg>();
        var results = new ArrayList<ToolResultBlock>();
        var confirmations = new ArrayList<ConfirmResult>();
        var consumed = new ArrayList<String>();
        if (frame.turn().waiting() != null && "continue".equals(frame.turn().waiting().key()))
            frame.signals().stream()
                    .filter(signal -> "continue".equals(signal.key()))
                    .forEach(signal -> consumed.add(signal.id()));
        for (var request : ThreadInteractions.pending(log).values()) {
            if (!frame.turn().turnId().equals(request.turnId())) continue;
            String id = String.valueOf(request.data().get("requestId"));
            var call =
                    JsonUtils.getJsonCodec()
                            .convertValue(request.data().get("call"), ToolUseBlock.class);
            var execution =
                    frame.tools().stream()
                            .filter(t -> t.request().call().callId().equals(call.getId()))
                            .findFirst();
            if ("external_execution".equals(request.data().get("kind")) && execution.isPresent()) {
                var result = execution.get().result();
                if (!result.state().terminal()) {
                    waitFor(context, null);
                    return;
                }
                var tool = execution.get();
                results.add(
                        normalizeExternalResult(
                                log,
                                hooks,
                                frame.turn().turnId(),
                                tool.request().executionId(),
                                call,
                                AgentScopeToolResults.convert(call, result),
                                DurableJson.hash(result)));
                continue;
            }
            String signalKey = "interaction:" + id;
            var signal =
                    frame.signals().stream().filter(s -> s.key().equals(signalKey)).findFirst();
            if (signal.isEmpty()) {
                waitFor(context, new WaitCondition(signalKey, 0));
                return;
            }
            if ("confirmation".equals(request.data().get("kind"))) {
                if (!signal.get().value().isBoolean())
                    throw new DurableException(
                            DurableException.Code.INVALID, "Confirmation signal must be boolean");
                confirmations.add(new ConfirmResult(signal.get().value().asBoolean(), call));
            } else if ("external_execution".equals(request.data().get("kind"))) {
                var value = signal.get().value();
                results.add(
                        normalizeExternalResult(
                                log,
                                hooks,
                                frame.turn().turnId(),
                                TransactionalSessionBackend.executionId(
                                        frame.definition().key(),
                                        frame.turn().turnId(),
                                        call.getId()),
                                call,
                                manualToolResult(call, value),
                                DurableJson.hash(value)));
            } else
                throw new DurableException(
                        DurableException.Code.INCOMPATIBLE, "Unknown native interaction kind");
            consumed.add(signal.get().id());
        }
        if (!results.isEmpty())
            input.add(
                    ToolResultMessage.builder()
                            .id(
                                    "results:"
                                            + DurableJson.hash(
                                                    results.stream()
                                                            .map(ToolResultBlock::getId)
                                                            .toList()))
                            .results(results)
                            .build());
        if (!confirmations.isEmpty())
            input.add(
                    UserMessage.builder()
                            .id("confirmation:" + DurableJson.hash(consumed))
                            .textContent("")
                            .metadata(Map.of(Msg.METADATA_CONFIRM_RESULTS, confirmations))
                            .build());
        if (!hasAppliedInput(log, frame.turn().turnId(), frame.turn().inputMessageId()))
            input.add(AgentScopeMessages.input(frame.input(), frame.turn().inputMessageId()));
        log.consuming(consumed);
        // Register the framework-level stop hook. DurableTurn.cancel() / heartbeat cancellation
        // run this before fencing the attempt, so partial output is committed synchronously and
        // model subscriptions are disposed without relying on the host calling core APIs.
        String abortTurnId = frame.turn().turnId();
        context.registerLocalAbort(
                () -> io.agentscope.core.journal.RecordedModels.cancelTurn(abortTurnId));
        var runtimeContext =
                RuntimeContext.builder()
                        .userId(frame.definition().key().session().namespace())
                        .sessionId(frame.definition().key().session().sessionId())
                        .threadId(frame.definition().key().threadId())
                        .runId(context.prepareRun().runId())
                        .turnId(frame.turn().turnId())
                        .put(HarnessContext.class, context)
                        .put(AgentExecutionHost.class, host)
                        .put(ModelInvocation.class, host)
                        .build();
        ThreadJournalStore logs =
                (key, ignored) -> {
                    if (!Objects.equals(
                                    key.userId(), frame.definition().key().session().namespace())
                            || !key.sessionId()
                                    .equals(frame.definition().key().session().sessionId())
                            || !key.threadId().equals(frame.definition().key().threadId()))
                        throw new DurableException(
                                DurableException.Code.INVALID,
                                "Agent tried to open a different Thread");
                    return log;
                };
        try (var agent =
                factory.apply(
                        new InvocationBinding(
                                new Binding(
                                        frame.definition(),
                                        runtimeContext,
                                        new DurableWorkspaceStore(
                                                context,
                                                host::resourceIdentity,
                                                host::resourceTimestamp)),
                                logs))) {
            if (agent.log(runtimeContext) != log)
                throw new DurableException(
                        DurableException.Code.INCOMPATIBLE,
                        "Adapter did not install the invocation journal");
            try {
                agent.stream(List.copyOf(input), runtimeContext)
                        .doOnNext(
                                event -> publishResultMetadata(context, log, runtimeContext, event))
                        // 真正中断 ReAct 内部循环：只取消外层 Flux 时，模型 HTTP 流仍会继续。
                        .doOnCancel(
                                () -> {
                                    if (agent instanceof io.agentscope.core.agent.AgentBase base) {
                                        base.interrupt();
                                    }
                                })
                        // Turn 取消后立即中断 agent 流；否则模型会一直读到自然结束，
                        // RecordedModels 也走 completed 而不是 cancelled，半截文本不会提交。
                        // kill-switch 下沉到框架层，不依赖宿主调用 cancelTurn：这样即便宿主的
                        // turn 注册表漏掉在飞订阅，或 stop 之后又有新订阅登记，也能在 200ms
                        // 内一次性 dispose 并尝试同步落盘。宿主的同步调用（在 stopped 置位
                        // 之前）仍然是成功落盘的主路径，这里是兜底，二者互补。
                        .takeUntilOther(
                                Flux.interval(Duration.ofMillis(200))
                                        .filter(
                                                ignored -> {
                                                    if (!context.cancelled()) return false;
                                                    io.agentscope.core.journal.RecordedModels
                                                            .cancelTurn(turnId);
                                                    return true;
                                                })
                                        .next()
                                        .then())
                        .blockLast();
            } finally {
                log.flushQueuedResultMetadata(runtimeContext.getTurnId());
            }
        } catch (java.util.concurrent.CancellationException cancelled) {
            // takeUntil cancels the agent stream; RunControl.guard turns that into a
            // CancellationException (a RuntimeException, not a DurableException). Return normally
            // so DurableRuntime settles CANCELLED via cancellationRequested instead of treating it
            // as an invalid native failure and retrying. Only swallow it for a cancelled Turn.
            if (context.cancelled()) return;
            throw cancelled;
        } catch (DurableException failure) {
            if (context.cancelled()) return;
            throw failure;
        } catch (RuntimeException failure) {
            // Use Core's provider-aware classification (429/5xx, transport/timeouts). The
            // framework Runtime stays independent of Core and still owns the retry budget.
            throw new DurableException(
                    ExecutionConfig.RETRYABLE_ERRORS.test(failure)
                            ? DurableException.Code.UNAVAILABLE
                            : DurableException.Code.INVALID,
                    failure.getMessage() == null
                            ? "Native invocation failed"
                            : failure.getMessage(),
                    failure);
        }
        if (pauseIfRequested(context)) return;
        if (host.yieldingForDrain()) return;
        if (host.waitingForNativeReconciliation()) {
            parkNativeToolOutcomes(
                    context, log, JournalProjection.read(log).uncertainToolCalls(), false);
            return;
        }
        if (host.waitingForModel() != null) {
            waitFor(context, host.waitingForModel());
            return;
        }
        if (host.pending())
            throw new DurableException(
                    DurableException.Code.UNAVAILABLE, "Native finalization is incomplete");
        if (completeInvocation(context, log, context.frameWithCheckpoint())) return;
        var invocation = latestInvocation(log, context.lease().turnId());
        if (invocation != null && invocation.outcome().status() == RunOutcome.Status.COMPLETED) {
            var pendingFrame = context.frame();
            if (hasPendingInput(pendingFrame)) {
                var latest = context.frameWithCheckpoint();
                context.commit(
                        new Commit(
                                "continue:" + invocation.runId(),
                                latest.turn().revision(),
                                latest.checkpoint(),
                                List.of(),
                                List.of(),
                                List.of(),
                                List.of(),
                                TurnStatus.RUNNING,
                                null,
                                null,
                                null));
                return;
            }
        }
        var pending =
                ThreadInteractions.pending(log).values().stream()
                        .filter(e -> context.lease().turnId().equals(e.turnId()))
                        .findFirst();
        if (pending.isPresent()) {
            var request = pending.get();
            var call =
                    JsonUtils.getJsonCodec()
                            .convertValue(request.data().get("call"), ToolUseBlock.class);
            boolean automatic =
                    "external_execution".equals(request.data().get("kind"))
                            && executors.containsKey(call.getName());
            waitFor(
                    context,
                    automatic
                            ? null
                            : new WaitCondition(
                                    "interaction:" + request.data().get("requestId"), 0));
        } else {
            waitFor(context, new WaitCondition("continue", 0));
        }
    }

    private static ToolResultBlock manualToolResult(ToolUseBlock call, JsonNode value) {
        if (ToolResponse.matches(value)) {
            var response = DurableJson.convert(value, ToolResponse.class);
            return new ToolResultBlock(
                            call.getId(),
                            call.getName(),
                            AgentScopeMessages.nativeContent(response.content()))
                    .withState(response.error() ? ToolResultState.ERROR : ToolResultState.SUCCESS);
        }
        return ToolResultBlock.text(value.isTextual() ? value.asText() : value.toString())
                .withIdAndName(call.getId(), call.getName())
                .withState(ToolResultState.SUCCESS);
    }

    private static ToolResultBlock normalizeExternalResult(
            BackendThreadJournal log,
            ToolHookJournal hooks,
            String turnId,
            String executionId,
            ToolUseBlock call,
            ToolResultBlock source,
            String digest) {
        return hooks.normalize(
                        executionId,
                        call,
                        source,
                        digest,
                        fact ->
                                log.append(
                                        turnId,
                                        List.of(
                                                Map.entry(
                                                        DurableEventSchemas.TOOL_NORMALIZED,
                                                        fact))))
                .block();
    }

    /**
     * Copies configured metadata off any native event. A value that arrives before the recorder's
     * final commit joins that batch; a late value is flushed after the stream ends, so the Run's
     * terminal events are never delayed by an optional payload.
     */
    private void publishResultMetadata(
            HarnessContext harnessContext,
            BackendThreadJournal log,
            RuntimeContext context,
            AgentEvent event) {
        if (resultMetadataKeys.isEmpty()) return;
        var attached = event.getMetadata();
        if (attached == null || attached.isEmpty()) return;
        var selected = new LinkedHashMap<String, Object>();
        for (String key : resultMetadataKeys) {
            if (attached.containsKey(key)) selected.put(key, attached.get(key));
        }
        if (selected.isEmpty()) return;
        // The value is hashed and written by the next commit. Dropping an unserializable
        // optional payload is better than failing the invocation after its result is produced.
        try {
            DurableJson.value(selected);
        } catch (RuntimeException ignored) {
            return;
        }
        log.queueResultMetadata(context.getRunId(), selected);
        // Best-effort live copy: the attached AG-UI client sees the result metadata before
        // run.ended closes its subscription. The committed x.result_metadata event stays the
        // source for reconnect replay. A serialization or publish failure here must not fail the
        // invocation that already produced its result.
        try {
            harnessContext.publish(
                    List.of(
                            new LiveEventInput(
                                    "x.result_metadata:"
                                            + context.getRunId()
                                            + ":"
                                            + DurableJson.hash(selected),
                                    System.currentTimeMillis(),
                                    "x.result_metadata",
                                    DurableJson.value(selected),
                                    context.getRunId(),
                                    null)));
        } catch (RuntimeException ignored) {
            // The durable event still carries the metadata for reconnect.
        }
    }

    private record NativeInvocation(String runId, RunOutcome outcome, Msg output) {}

    /** Reads invocation facts only; native journals do not own the durable Turn state. */
    private static NativeInvocation latestInvocation(ThreadJournal log, String turnId) {
        String runId = null;
        RunOutcome outcome = null;
        Msg output = null;
        for (var event : log.scanMetadata(log.replayStart(), log.head().seq())) {
            if ("state/restored".equals(event.type())) {
                runId = null;
                outcome = null;
                output = null;
            }
            if (!turnId.equals(event.turnId())) continue;
            if ("run/start".equals(event.type())) {
                runId = event.executionRunId();
                outcome = null;
                output = null;
            } else if (runId == null
                    && ("run/output".equals(event.type()) || "run/end".equals(event.type()))
                    && event.executionRunId() != null) {
                // The run started before the replay anchor; adopt its tail instead of
                // discarding a completed invocation the seed folded into state.
                runId = event.executionRunId();
            }
            if (!Objects.equals(runId, event.executionRunId())) continue;
            if ("run/output".equals(event.type()))
                output =
                        JsonUtils.getJsonCodec()
                                .convertValue(
                                        log.materialize(event).data().get("message"), Msg.class);
            if ("run/end".equals(event.type()))
                outcome = JsonUtils.getJsonCodec().convertValue(event.data(), RunOutcome.class);
        }
        return outcome == null ? null : new NativeInvocation(runId, outcome, output);
    }

    private static boolean hasAppliedInput(ThreadJournal log, String turnId, String inputId) {
        var seed = log.projectionSeed();
        if (seed != null && seed.appliedInputs().contains(inputId)) return true;
        long from = seed == null ? 0 : seed.asOfSeq();
        // An input recorded into state before the seed keeps its message identity; a suffix
        // scan alone would miss it.
        if (seed != null && seed.messageIds().contains(inputId)) return true;
        boolean applied = false;
        for (var event : log.scanMetadata(from, log.head().seq())) {
            if ("state/restored".equals(event.type())) applied = false;
            if ("input/applied".equals(event.type())
                    && turnId.equals(event.turnId())
                    && inputId.equals(event.data().get("inputId"))) applied = true;
        }
        return applied;
    }

    private static boolean hasPendingInput(Frame frame) {
        return frame.signals().stream()
                .anyMatch(signal -> Set.of("input:steer", "input:inject").contains(signal.key()));
    }

    private static boolean completeInvocation(HarnessContext context, BackendThreadJournal log) {
        // A late input/steer signal can arrive from another host; read it fresh before deciding.
        context.refreshFrame();
        return completeInvocation(context, log, context.frameWithCheckpoint());
    }

    private static boolean completeInvocation(
            HarnessContext context, BackendThreadJournal log, Frame frame) {
        var invocation = latestInvocation(log, frame.turn().turnId());
        if (invocation == null) return false;
        var outcome = invocation.outcome();
        if (outcome.status() != RunOutcome.Status.COMPLETED
                && outcome.status() != RunOutcome.Status.FAILED) return false;
        // A failed invocation can be retried by its host. Only explicit semantic results end a
        // task.
        if (outcome.status() == RunOutcome.Status.FAILED
                && !GenerateReason.MAX_ITERATIONS.name().equals(outcome.reason())
                && !GenerateReason.ALL_TOOLS_DENIED.name().equals(outcome.reason())) return false;
        // A late accepted input belongs to the same task and needs another invocation.
        if (outcome.status() == RunOutcome.Status.COMPLETED && hasPendingInput(frame)) return false;
        var status =
                outcome.status() == RunOutcome.Status.COMPLETED
                        ? TurnStatus.SUCCEEDED
                        : TurnStatus.FAILED;
        try {
            context.commit(
                    new Commit(
                            "native-finished:" + invocation.runId(),
                            frame.turn().revision(),
                            frame.checkpoint(),
                            List.of(),
                            List.of(),
                            List.of(),
                            List.of(),
                            status,
                            null,
                            DurableJson.value(
                                    invocation.output() == null
                                            ? null
                                            : AgentScopeMessages.output(
                                                    invocation.output(),
                                                    log.messageId(
                                                            frame.turn().turnId(),
                                                            invocation.output()))),
                            status == TurnStatus.FAILED ? outcome.reason() : null));
        } catch (DurableException conflict) {
            if (conflict.code() != DurableException.Code.CONFLICT) throw conflict;
            var latest = context.frame();
            if (outcome.status() == RunOutcome.Status.COMPLETED && hasPendingInput(latest))
                return false;
            if (latest.turn().revision() == frame.turn().revision()) throw conflict;
            throw new DurableException(
                    DurableException.Code.UNAVAILABLE,
                    "Turn changed while settling the invocation; retry from current state",
                    conflict);
        }
        return true;
    }

    /**
     * Offers an interrupted native run to the configured {@link InterruptedRunHandler}. The
     * default handler resumes, so the journal is only read when a policy is installed.
     *
     * @return {@code true} when the Turn was settled and must not execute
     */
    private boolean declineInterruptedRun(HarnessContext context, BackendThreadJournal log) {
        if (interruptedRunHandler == InterruptedRunHandler.RESUME) {
            return false;
        }
        var frame = context.frame();
        var projection = JournalProjection.read(log, log.projectionSeed(), ignored -> {});
        if (projection.activeRuns().isEmpty()) {
            return false;
        }
        // The runtime reconciles dispatched tools before invoking the adapter; a non-terminal
        // tool here means settlement would conflict, so keep the previous recovery path.
        if (frame.tools().stream().anyMatch(tool -> !tool.result().state().terminal())) {
            return false;
        }
        var settlement =
                interruptedRunHandler.decide(
                        new InterruptedRunHandler.InterruptedRun(
                                frame.definition().key(),
                                frame.definition(),
                                frame.turn(),
                                projection.activeRuns()));
        Objects.requireNonNull(
                settlement, "InterruptedRunHandler.decide must return a settlement, not null");
        if (settlement.isEmpty()) {
            return false;
        }
        settle(context, settlement.get().status(), settlement.get().reason());
        return true;
    }

    private static boolean pauseIfRequested(HarnessContext context) {
        // Pause is a control-plane change made by another host; refresh instead of trusting the
        // per-invocation frame cache, then only load the checkpoint when a commit is needed.
        context.refreshFrame();
        return pauseIfRequested(context, context.frameWithCheckpoint());
    }

    private static boolean pauseIfRequested(HarnessContext context, Frame frame) {
        if (frame.turn().status() != TurnStatus.PAUSING) return false;
        context.commit(
                new Commit(
                        "paused:" + UUID.randomUUID(),
                        frame.turn().revision(),
                        frame.checkpoint(),
                        List.of(),
                        List.of(),
                        List.of(),
                        List.of(),
                        TurnStatus.PAUSED,
                        frame.turn().waiting(),
                        null,
                        null));
        return true;
    }

    private static void waitFor(HarnessContext context, WaitCondition condition) {
        context.refreshFrame();
        var frame = context.frameWithCheckpoint();
        context.commit(
                new Commit(
                        "yield:" + UUID.randomUUID(),
                        frame.turn().revision(),
                        frame.checkpoint(),
                        List.of(),
                        List.of(),
                        List.of(),
                        List.of(),
                        TurnStatus.WAITING,
                        condition,
                        null,
                        null));
    }

    private JournalProjection resolveNativeToolOutcomes(
            HarnessContext context, BackendThreadJournal log, JournalProjection projection) {
        var pending = projection.uncertainToolCalls();
        if (pending.isEmpty()) return projection;
        var frame = context.frame();
        var evidence =
                frame.signals().stream()
                        .filter(
                                signal ->
                                        WaitCondition.NATIVE_TOOL_RECONCILIATION.equals(
                                                signal.key()))
                        .findFirst();
        if (evidence.isEmpty()) {
            parkNativeToolOutcomes(context, log, pending, false);
            return null;
        }
        var signal = evidence.get();
        var reconciliation = matchNativeEvidence(signal, pending);
        if (reconciliation == null) {
            context.rejectNativeToolReconciliation(signal);
            parkNativeToolOutcomes(context, log, pending, true);
            return null;
        }
        var calls = new LinkedHashMap<String, ToolUseBlock>();
        for (var message : projection.restore().getContext())
            for (var call : message.getContentBlocks(ToolUseBlock.class))
                if (pending.contains(call.getId())) calls.put(call.getId(), call);
        if (!calls.keySet().equals(pending)
                || !context.lease().turnId().equals(projection.positionTurnId()))
            throw new DurableException(
                    DurableException.Code.CONFLICT,
                    "Native tool request does not match the current checkpoint");
        String turnId = frame.turn().turnId();
        var hooks = new ToolHookJournal(toolHooks, frame.definition(), turnId, log);
        var outcomes = new LinkedHashMap<String, ToolResultBlock>();
        for (var result : reconciliation.outcomes()) {
            var call = calls.get(result.getId());
            String executionId =
                    TransactionalSessionBackend.executionId(
                            frame.definition().key(), turnId, call.getId());
            outcomes.put(
                    call.getId(),
                    normalizeExternalResult(
                            log,
                            hooks,
                            turnId,
                            executionId,
                            call,
                            result.withIdAndName(call.getId(), call.getName()),
                            DurableJson.hash(result)));
        }
        log.consuming(List.of(signal.id()));
        ThreadRecovery.reconcile(log, outcomes, reconciliation.evidenceRef());
        return JournalProjection.read(log);
    }

    private static NativeToolReconciliation matchNativeEvidence(
            Signal signal, Set<String> pending) {
        try {
            var command = DurableJson.convert(signal.value(), NativeToolReconciliation.class);
            if (command != null
                    && command.signalId().equals(signal.id())
                    && command.outcomes().stream()
                            .map(ToolResultBlock::getId)
                            .collect(Collectors.toSet())
                            .equals(pending)) return command;
        } catch (DurableException malformed) {
            if (malformed.code() != DurableException.Code.INVALID) throw malformed;
        }
        return null;
    }

    private static void parkNativeToolOutcomes(
            HarnessContext context,
            BackendThreadJournal log,
            Set<String> pending,
            boolean evidenceExamined) {
        var frame = context.frame();
        long now = frame.now();
        var sorted = pending.stream().sorted().toList();
        var last = reconcilingWait(log, context.lease().turnId());
        boolean same = last != null && last.pending().equals(sorted);
        // Only an expired wait or a freshly examined (and rejected) evidence opens a new
        // attempt: re-parks from retries, duplicate ticks, or unchanged waits refresh the
        // deadline without fast-forwarding the bound. Otherwise repeated re-parks could
        // settle UNKNOWN tools after seconds instead of minutes.
        boolean expired = !same || now >= last.deadline();
        int attempt = !same ? 1 : expired || evidenceExamined ? last.attempt() + 1 : last.attempt();
        long startedAt = same ? last.startedAt() : now;
        long deadline = Math.addExact(now, UNKNOWN_PARK_MILLIS);
        var condition =
                new WaitCondition(WaitCondition.NATIVE_TOOL_RECONCILIATION, deadline, sorted);
        if (condition.equals(frame.turn().waiting())) return;
        var events =
                sorted.stream()
                        .map(
                                callId ->
                                        new EventInput(
                                                "native-outcome-unknown:"
                                                        + DurableJson.hash(
                                                                List.of(
                                                                        frame.turn().turnId(),
                                                                        callId)),
                                                "tool.call.updated",
                                                DurableJson.value(
                                                        Map.of(
                                                                "callId",
                                                                callId,
                                                                "status",
                                                                "UNKNOWN",
                                                                "reason",
                                                                "execution_outcome_unconfirmed"))))
                        .toList();
        // One transaction for the marker and the WAITING status: a journal-only commit would
        // clear the wait, and a status-only commit would lose the attempt count on crash.
        log.appendWaiting(
                context.lease().turnId(),
                List.of(
                        Map.entry(
                                DurableEventSchemas.WAIT_RECONCILING,
                                Map.of(
                                        "startedAt",
                                        startedAt,
                                        "attempt",
                                        attempt,
                                        "deadline",
                                        deadline,
                                        "pending",
                                        sorted))),
                TurnStatus.WAITING,
                null,
                events,
                condition,
                null);
    }

    /**
     * Bounded UNKNOWN settlement: at most this many wakeups while native outcomes stay missing.
     */
    private static final int UNKNOWN_SETTLE_ATTEMPTS = 30;

    /**
     * Absolute cap on waiting for native outcomes before settling them as UNKNOWN.
     */
    private static final long UNKNOWN_SETTLE_WINDOW_MILLIS = 10L * 60 * 1000;

    /**
     * One waiting stretch between wakeups; the runtime re-invokes the host past the deadline.
     */
    private static final long UNKNOWN_PARK_MILLIS = 20_000;

    /**
     * Model-facing warning carried by every UNKNOWN-settled tool result. The turn completes
     * instead of parking forever; the model must verify the external state before retrying
     * anything that is not idempotent.
     */
    static final String UNKNOWN_OUTCOME_WARNING =
            "Outcome unknown: this tool call was still running when the turn stopped waiting for"
                    + " it (30 checks over 10 minutes). Do not assume it succeeded, failed, or had"
                    + " any particular side effect. Verify the external state before retrying"
                    + " anything that is not idempotent.";

    private record ReconcilingWait(
            long startedAt, int attempt, List<String> pending, long deadline) {}

    /**
     * Latest reconciliation wait episode for this Turn, or null before the first park.
     */
    private static ReconcilingWait reconcilingWait(BackendThreadJournal log, String turnId) {
        ReconcilingWait last = null;
        long upper = log.head().seq();
        for (var event : log.scanMetadata(log.replayStart(), upper)) {
            if (!turnId.equals(event.turnId())
                    || !DurableEventSchemas.WAIT_RECONCILING.equals(event.type())) continue;
            var data = log.materialize(event).data();
            long startedAt =
                    data.get("startedAt") instanceof Number started ? started.longValue() : 0L;
            int attempt = data.get("attempt") instanceof Number count ? count.intValue() : 0;
            var pending = new ArrayList<String>();
            if (data.get("pending") instanceof List<?> ids)
                for (var id : ids) pending.add(String.valueOf(id));
            // Markers written before deadlines existed count as expired: the next park opens a
            // fresh window instead of inheriting an unbounded one.
            long deadline = data.get("deadline") instanceof Number until ? until.longValue() : 0L;
            last = new ReconcilingWait(startedAt, attempt, List.copyOf(pending), deadline);
        }
        return last;
    }

    /**
     * Settles native tools as UNKNOWN once the wait bound is exhausted: 30 wakeups or 10 minutes
     * with the same calls still unconfirmed. Returns true when it committed the terminal turn.
     * Frame-level external executions keep their own deadlines and still conflict here.
     */
    private boolean escalateUnknownOutcomes(
            HarnessContext context,
            BackendThreadJournal log,
            String turnId,
            JournalProjection projection) {
        var uncertain = projection.uncertainToolCalls().stream().sorted().toList();
        if (uncertain.isEmpty()) return false;
        var wait = reconcilingWait(log, turnId);
        if (wait == null || !wait.pending().equals(uncertain)) return false;
        long now = context.frame().now();
        if (wait.attempt() < UNKNOWN_SETTLE_ATTEMPTS
                && now - wait.startedAt() < UNKNOWN_SETTLE_WINDOW_MILLIS) return false;
        if (context.frame().tools().stream().anyMatch(tool -> !tool.result().state().terminal()))
            return false;
        settleUnknown(context, uncertain);
        return true;
    }

    @Override
    public void settle(HarnessContext context, TurnStatus status, String error) {
        if (status != TurnStatus.CANCELLED
                && status != TurnStatus.FAILED
                && status != TurnStatus.INTERRUPTED)
            throw new IllegalArgumentException(
                    "Settlement requires FAILED, CANCELLED, or INTERRUPTED");
        context.refreshFrame();
        String reason =
                status == TurnStatus.CANCELLED
                        ? "cancelled"
                        : status == TurnStatus.INTERRUPTED ? "interrupted" : "failed";
        settleWith(
                context,
                status,
                error,
                reason,
                status.name(),
                call ->
                        ToolResultBlock.text(
                                        "Tool did not execute because the Turn was " + reason + ".")
                                .withIdAndName(call.getId(), call.getName())
                                .withState(ToolResultState.INTERRUPTED),
                true);
    }

    /**
     * Bounded UNKNOWN settlement for native tools whose outcome never arrived: 30 wakeups or 10
     * minutes with the same calls unconfirmed. The Turn SUCCEEDS with truthful UNKNOWN results
     * carrying the model-facing warning instead of parking forever; frame-level external
     * executions keep their own deadlines and still conflict.
     */
    private void settleUnknown(HarnessContext context, List<String> pending) {
        context.refreshFrame();
        settleWith(
                context,
                TurnStatus.SUCCEEDED,
                null,
                "unknown",
                "UNKNOWN",
                call ->
                        ToolResultBlock.text(UNKNOWN_OUTCOME_WARNING)
                                .withIdAndName(call.getId(), call.getName())
                                .withState(ToolResultState.INTERRUPTED)
                                .withExecutionDetails(
                                        new ToolExecutionDetails(
                                                "native",
                                                ToolExecutionDetails.Outcome.UNKNOWN,
                                                null,
                                                false)),
                false);
    }

    private void settleWith(
            HarnessContext context,
            TurnStatus status,
            String error,
            String reason,
            String settlementLabel,
            Function<ToolUseBlock, ToolResultBlock> buildSynthetic,
            boolean resolveFirst) {
        var frame = context.frame();
        if (frame.tools().stream().anyMatch(tool -> !tool.result().state().terminal()))
            throw new DurableException(
                    DurableException.Code.CONFLICT,
                    "External tool outcome requires reconciliation");
        var log = new BackendThreadJournal(context, executors, bindings);
        var projection = JournalProjection.read(log);
        String turnId = context.lease().turnId();
        var thread = context.lease().thread();
        var executions =
                frame.tools().stream()
                        .collect(
                                Collectors.toMap(
                                        tool -> tool.request().call().callId(),
                                        Function.identity()));
        if (resolveFirst
                && projection.uncertainToolCalls().stream()
                        .anyMatch(id -> !executions.containsKey(id))) {
            projection = resolveNativeToolOutcomes(context, log, projection);
            if (projection == null) return;
            frame = context.frame();
        }
        var state = projection.restore();
        if (state == null)
            state =
                    AgentState.builder()
                            .userId(thread.session().namespace())
                            .sessionId(thread.session().sessionId())
                            .threadId(thread.threadId())
                            .build();
        var hooks = new ToolHookJournal(toolHooks, frame.definition(), turnId, log);
        hooks.normalizeRecovered(
                        state,
                        fact ->
                                log.append(
                                        turnId,
                                        List.of(
                                                Map.entry(
                                                        DurableEventSchemas.TOOL_NORMALIZED,
                                                        fact))))
                .block();
        var facts = new ArrayList<Map.Entry<String, Object>>();
        var calls = new LinkedHashMap<String, ToolUseBlock>();
        var responses = new LinkedHashMap<String, Signal>();
        var messages = state.contextMutable();
        String materializedRun =
                materializeUnappliedAssistant(
                        log, turnId, status, messages, facts, status != TurnStatus.SUCCEEDED);
        if (turnId.equals(projection.positionTurnId())) {
            var pending = MessageUtils.pendingToolUseIds(messages);
            var assistant = MessageUtils.lastAssistantMessage(messages);
            if (assistant != null)
                for (var call : assistant.getContentBlocks(ToolUseBlock.class))
                    if (pending.contains(call.getId())) calls.put(call.getId(), call);
        }
        var completed = new HashSet<String>();
        for (var message : messages)
            for (var result : message.getContentBlocks(ToolResultBlock.class))
                if (!result.isSuspended()) completed.add(result.getId());
        for (var request : ThreadInteractions.pending(log).values()) {
            if (!turnId.equals(request.turnId())) continue;
            var call =
                    JsonUtils.getJsonCodec()
                            .convertValue(request.data().get("call"), ToolUseBlock.class);
            calls.put(call.getId(), call);
            if ("external_execution".equals(request.data().get("kind"))
                    && !executions.containsKey(call.getId())) {
                String signalKey = "interaction:" + request.data().get("requestId");
                frame.signals().stream()
                        .filter(signal -> signal.key().equals(signalKey))
                        .findFirst()
                        .ifPresent(signal -> responses.put(call.getId(), signal));
            }
            boolean resolved =
                    completed.contains(call.getId())
                            || executions.containsKey(call.getId())
                            || responses.containsKey(call.getId());
            facts.add(
                    Map.entry(
                            "interaction/resolved",
                            Map.of(
                                    "requestId",
                                    request.data().get("requestId"),
                                    "kind",
                                    request.data().get("kind"),
                                    "status",
                                    resolved ? "resolved" : "cancelled")));
        }
        for (var call : calls.values()) {
            String callId = call.getId();
            if (completed.contains(callId)) continue;
            var execution = executions.get(callId);
            var response = responses.get(callId);
            ToolResultBlock result;
            boolean synthetic = execution == null && response == null;
            if (execution != null) {
                var provider = execution.result();
                result =
                        normalizeExternalResult(
                                log,
                                hooks,
                                turnId,
                                execution.request().executionId(),
                                call,
                                AgentScopeToolResults.convert(call, provider),
                                DurableJson.hash(provider));
            } else if (response != null) {
                result =
                        normalizeExternalResult(
                                log,
                                hooks,
                                turnId,
                                TransactionalSessionBackend.executionId(thread, turnId, callId),
                                call,
                                manualToolResult(call, response.value()),
                                DurableJson.hash(response.value()));
            } else {
                result = buildSynthetic.apply(call);
            }
            var message =
                    ToolResultMessage.builder()
                            .id("settled:" + DurableJson.hash(List.of(turnId, callId)))
                            .result(result)
                            .build();
            messages.add(message);
            facts.add(
                    Map.entry(
                            "tool/result",
                            synthetic
                                    ? Map.of(
                                            "message",
                                            message,
                                            "synthetic",
                                            true,
                                            "settlement",
                                            settlementLabel)
                                    : Map.of("message", message)));
        }
        for (int i = 0; i < messages.size(); i++) {
            var content = new ArrayList<ContentBlock>();
            for (var block : messages.get(i).getContent())
                content.add(
                        block instanceof ToolUseBlock call && calls.containsKey(call.getId())
                                ? call.withState(ToolCallState.FINISHED)
                                : block);
            messages.set(i, messages.get(i).withContent(content));
        }
        AgentScopeToolResults.joinCompletedBatch(messages);
        facts.add(
                Map.entry(
                        "state/checkpoint",
                        Map.of(
                                "stateJson",
                                state.toJson(),
                                "projectorVersion",
                                1,
                                "reason",
                                reason)));
        if (!projection.activeRuns().isEmpty() || !projection.uncertainToolCalls().isEmpty())
            facts.add(
                    Map.entry(
                            "recovery/applied",
                            Map.of(
                                    "interruptedRuns",
                                    projection.activeRuns(),
                                    "resolvedToolCallIds",
                                    executions.keySet(),
                                    "reason",
                                    reason)));
        log.consuming(responses.values().stream().map(Signal::id).toList());
        log.append(turnId, facts, status, error, materializedRun);
    }

    /**
     * Materializes a committed but never-applied {@code model/end(completed)} as a {@code
     * message/assistant} fact before tool settlement runs. The crash window sits between the
     * model-outcome commit and the state-checkpoint commit: without this the assistant (and its
     * tool calls) vanishes while the tool results below still settle as INTERRUPTED, leaving a
     * dangling result with no request. Message-id dedup: a response whose native id already
     * appears in the restored context is skipped, so replay plus settle never duplicates it.
     *
     * @return the interrupted native Run that produced the materialized facts, or null when
     * nothing needed materializing. The caller attributes the settlement batch to it so the
     * assistant rejoins the interrupted Run instead of naming a Run that was never created.
     */
    private static String materializeUnappliedAssistant(
            BackendThreadJournal log,
            String turnId,
            TurnStatus status,
            List<Msg> messages,
            List<Map.Entry<String, Object>> facts,
            boolean interrupted) {
        var known = new HashSet<String>();
        for (var message : messages) known.add(message.getId());
        String name = null;
        for (var message : messages)
            if (message.getRole() == io.agentscope.core.message.MsgRole.ASSISTANT
                    && message.getName() != null) name = message.getName();
        if (name == null) name = "assistant";
        long upper = log.head().seq();
        String materializedRun = null;
        for (var event : log.scanMetadata(log.replayStart(), upper)) {
            if (!turnId.equals(event.turnId()) || !"model/end".equals(event.type())) continue;
            var data = log.materialize(event).data();
            if (!"completed".equals(String.valueOf(data.get("status")))) continue;
            if (!(data.get(ModelCapture.OUTCOME) instanceof Map<?, ?> outcome)) continue;
            if (!(outcome.get("responses") instanceof List<?> responses)) continue;
            for (var raw : responses) {
                String responseId = null;
                List<ContentBlock> blocks = null;
                List<?> rawBlocks = List.of();
                try {
                    if (!(raw instanceof Map<?, ?> response)) continue;
                    Object id = response.get("id");
                    responseId = id == null ? null : String.valueOf(id);
                    Object content = response.get("content");
                    if (content instanceof List<?> list) rawBlocks = list;
                    blocks =
                            content == null
                                    ? List.of()
                                    : JsonUtils.getJsonCodec()
                                            .convertValue(
                                                    content,
                                                    new com.fasterxml.jackson.core.type
                                                                    .TypeReference<
                                                            List<ContentBlock>>() {});
                } catch (RuntimeException convertError) {
                    continue;
                }
                if (responseId == null || !known.add(responseId)) continue;
                if (blocks == null) blocks = List.of();
                if (blocks.isEmpty()) continue;
                var assistant =
                        io.agentscope.core.message.AssistantMessage.builder()
                                .id(responseId)
                                .name(name)
                                .content(blocks)
                                .metadata(
                                        interrupted
                                                ? Map.of(
                                                        "interrupted",
                                                        true,
                                                        "settlement",
                                                        status.name())
                                                : Map.of("settlement", status.name()))
                                .build();
                messages.add(assistant);
                var payload = new LinkedHashMap<String, Object>();
                payload.put("message", assistant);
                if (data.get("modelCallId") != null)
                    payload.put("modelCallId", String.valueOf(data.get("modelCallId")));
                // Carry the interrupted Step so the completed event rejoins it; the commit path
                // stamps the event's Run/Step onto the public message like recorder-written
                // facts. Without it the assistant would float outside the interrupted Run.
                if (data.get("stepId") instanceof String stepId) payload.put("stepId", stepId);
                facts.add(Map.entry("message/assistant", payload));
                // Store the raw frozen block maps, not the converted objects: the commit path
                // converts them exactly like recorder-written facts, avoiding a lossy double
                // round-trip through the in-memory model.
                for (int i = 0; i < blocks.size() && i < rawBlocks.size(); i++) {
                    if (!(blocks.get(i) instanceof ToolUseBlock)) continue;
                    var rawBlock = rawBlocks.get(i);
                    if (!(rawBlock instanceof Map<?, ?> block)) continue;
                    Object callId = block.get("id");
                    if (callId == null) continue;
                    facts.add(
                            Map.entry(
                                    "tool/requested",
                                    Map.of(
                                            "messageId",
                                            assistant.getId(),
                                            "toolCallId",
                                            String.valueOf(callId),
                                            "call",
                                            rawBlock)));
                }
                if (event.executionRunId() != null) materializedRun = event.executionRunId();
            }
        }
        return materializedRun;
    }
}
