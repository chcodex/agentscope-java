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
package io.agentscope.core.journal;

import io.agentscope.core.agent.AgentExecutionHost;
import io.agentscope.core.agent.RuntimeContext;
import io.agentscope.core.message.ContentBlock;
import io.agentscope.core.message.Msg;
import io.agentscope.core.message.MsgRole;
import io.agentscope.core.message.TextBlock;
import io.agentscope.core.middleware.ModelCallInput;
import io.agentscope.core.model.ChatResponse;
import io.agentscope.core.model.ChatUsage;
import io.agentscope.core.model.GenerateOptions;
import io.agentscope.core.model.Model;
import io.agentscope.core.model.ModelRequestObserver;
import io.agentscope.core.model.ModelSchedulers;
import io.agentscope.core.model.ToolSchema;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import org.reactivestreams.Subscription;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/** Records the final adapter boundary, including auxiliary/fallback calls and cancellation. */
public final class RecordedModels {
    private RecordedModels() {}

    /**
     * In-flight model subscriptions by turn. Reaching {@code doOnCancel} through the normal
     * agent chain is not guaranteed (a leaked or duplicate subscription keeps streaming after
     * stop); the stop path calls {@link #cancelTurn(String)} to dispose every tracked
     * subscription of the turn synchronously.
     *
     * <p>{@code cancelled} and {@code subscriptions} live under one monitor so that a subscription
     * registered after a stop cannot slip into a fresh set and escape disposal.
     */
    private static final ConcurrentHashMap<String, Turn> IN_FLIGHT = new ConcurrentHashMap<>();

    /** One in-flight model subscription plus the callback that flushes its partial output. */
    private record InFlight(Subscription subscription, Runnable commit) {}

    /** Per-turn registry state; every field is guarded by {@code synchronized (this)}. */
    private static final class Turn {
        java.util.Set<InFlight> subscriptions =
                java.util.Collections.newSetFromMap(new ConcurrentHashMap<>());
        boolean cancelled;
        long cancelledAtNanos;
        boolean cleanupScheduled;
    }

    /** How long a cancelled turn id is remembered so late-registering subscriptions are caught. */
    private static final long CANCEL_MEMORY_NANOS =
            java.util.concurrent.TimeUnit.SECONDS.toNanos(2);

    /**
     * Commit partial output and dispose every tracked model subscription of the turn; no-op when
     * none are tracked.
     *
     * <p>The commit runs here, synchronously, before the gateway sets {@code stopped} or interrupts
     * the worker thread. Once either happens, {@code HarnessContext.check()} rejects every journal
     * write and the partial assistant message can never be persisted.
     */
    public static void cancelTurn(String turnId) {
        if (turnId == null || turnId.isBlank()) return;
        Turn turn = IN_FLIGHT.get(turnId);
        if (turn == null) {
            IN_FLIGHT.putIfAbsent(turnId, new Turn());
            turn = IN_FLIGHT.get(turnId);
        }
        List<InFlight> snapshot;
        boolean scheduleCleanup;
        synchronized (turn) {
            turn.cancelled = true;
            turn.cancelledAtNanos = System.nanoTime();
            snapshot = new ArrayList<>(turn.subscriptions);
            scheduleCleanup = !turn.cleanupScheduled;
            turn.cleanupScheduled = true;
        }
        for (InFlight entry : snapshot) dispose(entry);
        if (scheduleCleanup) {
            scheduleTombstoneCleanup(turnId, turn);
        }
    }

    /** Retire a cancelled turn's tombstone after the memory window, even without later traffic. */
    private static void scheduleTombstoneCleanup(final String turnId, final Turn turn) {
        final long delayNanos = CANCEL_MEMORY_NANOS;
        try {
            JournalSchedulers.timer()
                    .schedule(
                            () -> {
                                synchronized (turn) {
                                    if (turn.cancelled
                                            && System.nanoTime() - turn.cancelledAtNanos
                                                    >= delayNanos) IN_FLIGHT.remove(turnId, turn);
                                }
                            },
                            delayNanos,
                            java.util.concurrent.TimeUnit.NANOSECONDS);
        } catch (RuntimeException ignored) {
            // Shutting down: no further registrations to protect.
        }
    }

    private static void dispose(InFlight entry) {
        try {
            entry.commit().run();
        } catch (RuntimeException ignored) {
            // Best effort: one bad commit must not spare the other subscriptions.
        }
        try {
            entry.subscription().cancel();
        } catch (RuntimeException ignored) {
            // Best effort: one bad subscription must not spare the rest.
        }
    }

    private static void track(java.util.Set<String> turnIds, InFlight entry) {
        if (turnIds == null || turnIds.isEmpty() || entry == null) return;
        long now = System.nanoTime();
        for (String turnId : turnIds) {
            Turn turn = IN_FLIGHT.computeIfAbsent(turnId, key -> new Turn());
            boolean disposeNow;
            synchronized (turn) {
                // Remember a kill-switch only briefly: long enough to catch a subscription
                // registered in the stop window, short enough not to strand a reused turn id.
                disposeNow = turn.cancelled && now - turn.cancelledAtNanos < CANCEL_MEMORY_NANOS;
                if (disposeNow) {
                    // keep the tombstone but do not retain the new subscription
                } else {
                    turn.cancelled = false;
                    turn.subscriptions.add(entry);
                }
            }
            // A subscription appearing after the kill-switch fired must be disposed now; leaving
            // it in a fresh set would let the model keep streaming after stop.
            if (disposeNow) dispose(entry);
        }
    }

    private static void untrack(java.util.Set<String> turnIds, InFlight entry) {
        if (turnIds == null || turnIds.isEmpty() || entry == null) return;
        for (String turnId : turnIds) {
            Turn turn = IN_FLIGHT.get(turnId);
            if (turn == null) continue;
            synchronized (turn) {
                turn.subscriptions.remove(entry);
                // Only retire the tombstone after its memory window has elapsed; retiring it
                // immediately would let a late-registering subscription in the stop window escape.
                if (turn.subscriptions.isEmpty()
                        && turn.cancelled
                        && System.nanoTime() - turn.cancelledAtNanos >= CANCEL_MEMORY_NANOS)
                    IN_FLIGHT.remove(turnId, turn);
            }
        }
    }

    public interface ManagedModel extends Model {}

    public static Model wrap(Model model, RuntimeContext context, String purpose) {
        if (model instanceof ManagedModel || InvocationRecorder.from(context) == null) return model;
        return new Recorded(model, context, purpose);
    }

    private record Recorded(Model delegate, RuntimeContext context, String purpose)
            implements ManagedModel {
        public String getModelName() {
            return delegate.getModelName();
        }

        public boolean supportsNativeStructuredOutput() {
            return delegate.supportsNativeStructuredOutput();
        }

        public boolean supportsNativeStructuredOutputWithTools() {
            return delegate.supportsNativeStructuredOutputWithTools();
        }

        public int getContextWindowSize() {
            return delegate.getContextWindowSize();
        }

        public Flux<ChatResponse> stream(
                List<Msg> messages, List<ToolSchema> tools, GenerateOptions options) {
            return Flux.defer(
                    () -> {
                        var invocation = context.get(ModelInvocation.class);
                        return invocation == null
                                ? invoke(UUID.randomUUID().toString(), messages, tools, options)
                                : invocation.stream(
                                        delegate.getModelName(),
                                        purpose,
                                        messages,
                                        tools,
                                        options,
                                        id -> invoke(id, messages, tools, options));
                    });
        }

        private Flux<ChatResponse> invoke(
                String callId,
                List<Msg> messages,
                List<ToolSchema> tools,
                GenerateOptions options) {
            return Flux.defer(
                    () -> {
                        var recorder = InvocationRecorder.from(context);
                        var host = context.get(ModelInvocation.class);
                        var input = new ModelCallInput(messages, tools, options, delegate);
                        var route =
                                host == null
                                        ? new ModelInvocation.Direct()
                                        : Objects.requireNonNull(
                                                host.route(
                                                        new ModelInvocation.Call(
                                                                callId, purpose, input)),
                                                "model invocation route");
                        var pending = recorder.pendingModelCallId();
                        if (route instanceof ModelInvocation.Suspend suspended) {
                            if (!"REASONING".equals(purpose) || context.getTurnId() == null)
                                return Flux.error(
                                        new JournalException(
                                                "A model handoff requires reasoning and a Turn"
                                                        + " ID"));
                            var admission =
                                    callId.equals(pending) ? Mono.<Void>empty() : before(callId);
                            return admission
                                    .then(
                                            recorder.prepareModelHandoff(
                                                    input,
                                                    callId,
                                                    purpose,
                                                    context.getAgentState()))
                                    .then(suspended.handoff())
                                    .thenMany(Flux.error(new AgentExecutionHost.Paused()));
                        }
                        Mono<Void> admission;
                        Flux<ChatResponse> responses;
                        boolean handoff = route instanceof ModelInvocation.Resume;
                        if (route instanceof ModelInvocation.Resume resumed) {
                            if (!callId.equals(pending))
                                return Flux.error(
                                        new JournalException(
                                                "Model result must resume the pending call "
                                                        + pending));
                            admission = Mono.empty();
                            responses = resumed.responses();
                        } else {
                            if (pending != null && "REASONING".equals(purpose))
                                return Flux.error(
                                        new JournalException(
                                                "Cannot call the model while waiting for "
                                                        + pending));
                            admission = before(callId);
                            responses = Flux.defer(() -> delegate.stream(messages, tools, options));
                        }
                        var last = new AtomicReference<ChatResponse>();
                        // StringBuffer: onNext (model thread) appends while cancelTurn (gateway
                        // thread) snapshots; a plain StringBuilder can yield a torn snapshot.
                        var partialText = new StringBuffer();
                        // Set only after a successful flush so a failed attempt stays retryable by
                        // the other cancellation path instead of being permanently latched.
                        final boolean[] partialCommitted = {false};
                        final Object partialLock = new Object();
                        var usage = new AtomicReference<ChatUsage>();
                        var responseRecorded = new java.util.concurrent.atomic.AtomicBoolean(false);
                        var responseId = new java.util.concurrent.atomic.AtomicReference<String>();
                        var requests = new RecordedModelRequests(recorder, callId, purpose);
                        java.util.Set<String> registryKeys = new java.util.LinkedHashSet<>();
                        if (context != null
                                && context.getTurnId() != null
                                && !context.getTurnId().isBlank()) {
                            registryKeys.add(context.getTurnId());
                        }
                        if (recorder != null) {
                            try {
                                // agent 内部 rc 未必带 turnId；recorder 是按 turn 创建的，两边都登记，
                                // 以免 key 对不上导致 kill-switch 找不到订阅。
                                String recorderTurnId = recorder.turnId();
                                if (recorderTurnId != null && !recorderTurnId.isBlank()) {
                                    registryKeys.add(recorderTurnId);
                                }
                            } catch (RuntimeException ignored) {
                                // 拿不到就不登记，和之前行为一致。
                            }
                        }
                        final java.util.Set<String> registryTurnIds =
                                java.util.Collections.unmodifiableSet(registryKeys);
                        // kill-switch 与 doOnCancel 共用同一个落盘回调。锁下只在落盘成功后置位：
                        // 失败保留可重试状态，让另一条取消路径仍能提交半截文本。
                        Runnable partialCommit =
                                () -> {
                                    synchronized (partialLock) {
                                        if (partialCommitted[0]) return;
                                        boolean ok =
                                                commitPartial(
                                                        recorder,
                                                        callId,
                                                        partialText.toString(),
                                                        context);
                                        partialCommitted[0] = ok;
                                    }
                                };
                        java.util.concurrent.atomic.AtomicReference<InFlight> liveEntry =
                                new java.util.concurrent.atomic.AtomicReference<>();
                        var committedResponses =
                                responses
                                        .doOnSubscribe(
                                                subscription -> {
                                                    InFlight entry =
                                                            new InFlight(
                                                                    subscription, partialCommit);
                                                    liveEntry.set(entry);
                                                    track(registryTurnIds, entry);
                                                })
                                        .doFinally(
                                                signal -> untrack(registryTurnIds, liveEntry.get()))
                                        .doOnNext(
                                                chunk -> {
                                                    last.set(chunk);
                                                    for (ContentBlock block : chunk.getContent()) {
                                                        if (block instanceof TextBlock text) {
                                                            partialText.append(text.getText());
                                                        }
                                                    }
                                                    if (chunk.getUsage() != null)
                                                        usage.set(chunk.getUsage());
                                                    if (chunk.getId() != null
                                                            && responseRecorded.compareAndSet(
                                                                    false, true)) {
                                                        responseId.set(chunk.getId());
                                                        recorder.append(
                                                                "model/response",
                                                                Map.of(
                                                                        "modelCallId",
                                                                        callId,
                                                                        "responseId",
                                                                        chunk.getId(),
                                                                        "purpose",
                                                                        purpose));
                                                    }
                                                    Map<String, Object> payload =
                                                            Map.of(
                                                                    "modelCallId",
                                                                    callId,
                                                                    "purpose",
                                                                    purpose,
                                                                    "chunk",
                                                                    chunk);
                                                    if (handoff) {
                                                        var resumedPayload =
                                                                new LinkedHashMap<>(payload);
                                                        resumedPayload.put("modelHandoff", true);
                                                        payload = resumedPayload;
                                                    }
                                                    recorder.liveOnly("model/chunk", payload);
                                                })
                                        .doOnCancel(partialCommit)
                                        .contextWrite(
                                                context ->
                                                        context.put(
                                                                ModelRequestObserver.class,
                                                                requests));
                        return Flux.usingWhen(
                                admission
                                        .then(
                                                recorder.prepareModel(
                                                        input,
                                                        callId,
                                                        purpose,
                                                        context.getAgentState()))
                                        .thenReturn(callId),
                                id -> committedResponses,
                                id ->
                                        end(
                                                recorder,
                                                id,
                                                "completed",
                                                last.get(),
                                                requests.count() == 0
                                                        ? usage.get()
                                                        : requests.latestUsage(),
                                                requests.count(),
                                                null,
                                                responseId.get()),
                                (id, error) ->
                                        JournalException.causedBy(error)
                                                        || error
                                                                instanceof AgentExecutionHost.Paused
                                                ? Mono.empty()
                                                : end(
                                                        recorder,
                                                        id,
                                                        "failed",
                                                        last.get(),
                                                        requests.count() == 0
                                                                ? usage.get()
                                                                : requests.latestUsage(),
                                                        requests.count(),
                                                        error,
                                                        responseId.get()),
                                id ->
                                        end(
                                                recorder,
                                                id,
                                                "cancelled",
                                                last.get(),
                                                requests.count() == 0
                                                        ? usage.get()
                                                        : requests.latestUsage(),
                                                requests.count(),
                                                null,
                                                responseId.get()));
                    });
        }

        /**
         * 取消时同步落盘半截输出：usingWhen 的 asyncCancel 在取消上下文里可能被取消，
         * 这里直接 append + flushNow，不依赖任何异步回调。
         *
         * @return 是否落盘成功；失败时保留可重试状态，让另一条取消路径再试一次。
         */
        private boolean commitPartial(
                InvocationRecorder recorder, String id, String text, RuntimeContext context) {
            if (text == null || text.isBlank()) return true;
            try {
                Msg partial =
                        Msg.builder()
                                .id("partial:" + id)
                                .role(MsgRole.ASSISTANT)
                                .content(TextBlock.builder().text(text).build())
                                .build();
                recorder.append(
                        "message/assistant",
                        Map.of(
                                "message", partial,
                                "modelCallId", id,
                                "partial", true));
                var state = context.getAgentState();
                if (state != null) {
                    if (state.getContext().stream()
                            .noneMatch(message -> partial.getId().equals(message.getId()))) {
                        state.contextMutable().add(partial);
                    }
                    recorder.append(
                            "state/checkpoint",
                            Map.of(
                                    "stateJson",
                                    state.toJson(),
                                    "projectorVersion",
                                    1,
                                    "reason",
                                    "partial-on-cancel"));
                }
                // message/assistant 不是 flush 边界，取消后不会再有事件触发导出；
                // 这里同步刷一次，否则半截行永远落不到 chat_message。
                recorder.flushNow();
                return true;
            } catch (RuntimeException error) {
                System.getLogger(RecordedModels.class.getName())
                        .log(System.Logger.Level.WARNING, "partial commit failed", error);
                return false;
            }
        }

        private Mono<Void> end(
                InvocationRecorder recorder,
                String id,
                String status,
                ChatResponse last,
                ChatUsage usage,
                int observedRequests,
                Throwable error,
                String firstResponseId) {
            // Streaming assemblers can mint a per-delta id while the terminal response carries the
            // provider id. Record that final identity too so recovery can map the committed
            // assistant message back to its streamed preview.
            if (last != null && last.getId() != null && !last.getId().equals(firstResponseId))
                recorder.append(
                        "model/response",
                        Map.of("modelCallId", id, "responseId", last.getId(), "purpose", purpose));
            var payload = new LinkedHashMap<String, Object>();
            payload.put("modelCallId", id);
            payload.put("status", status);
            payload.put("model", delegate.getModelName());
            payload.put("purpose", purpose);
            payload.put(
                    "requestObservation",
                    observedRequests == 0 ? "model_call" : "provider_attempts");
            payload.put("observedRequests", observedRequests);
            payload.put("usage", usage);
            if (last != null) {
                payload.put("finishReason", last.getFinishReason());
            }
            if (error != null) payload.put("errorType", error.getClass().getName());
            var policy = context.get(ModelCallPolicy.CONTEXT_KEY);
            Mono<Void> after =
                    policy instanceof ModelCallPolicy configured && configured.hasAfterCall()
                            ? Mono.<Void>fromRunnable(
                                            () ->
                                                    configured.afterCall(
                                                            id,
                                                            delegate.getModelName(),
                                                            status,
                                                            usage,
                                                            context))
                                    .subscribeOn(ModelSchedulers.requests())
                            : Mono.empty();
            // 取消时的半截落盘只由同步路径负责：doOnCancel（正常取消传播）和 cancelTurn
            // （kill-switch 的显式 dispose）。这里若再 CAS 一次，会抢先置位 partialCommitted
            // 却只返回一个异步 Mono；取消上下文不订阅它，半截文本就永久丢失。
            return recorder.record("model/end", payload).then(after);
        }

        private Mono<Void> before(String callId) {
            var policy = context.get(ModelCallPolicy.CONTEXT_KEY);
            if (!(policy instanceof ModelCallPolicy configured) || !configured.hasBeforeCall())
                return Mono.empty();
            return Mono.<Void>fromRunnable(
                            () -> configured.beforeCall(callId, delegate.getModelName(), context))
                    .subscribeOn(ModelSchedulers.requests());
        }
    }
}
