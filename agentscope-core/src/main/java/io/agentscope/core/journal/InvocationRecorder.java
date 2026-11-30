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

import io.agentscope.core.agent.AgentExecutionPosition;
import io.agentscope.core.agent.RunOutcome;
import io.agentscope.core.agent.RuntimeContext;
import io.agentscope.core.event.AgentEvent;
import io.agentscope.core.event.CustomEvent;
import io.agentscope.core.event.ExternalExecutionResultEvent;
import io.agentscope.core.event.RequireExternalExecutionEvent;
import io.agentscope.core.event.RequireUserConfirmEvent;
import io.agentscope.core.event.TextBlockDeltaEvent;
import io.agentscope.core.event.ThinkingBlockDeltaEvent;
import io.agentscope.core.event.ToolCallDeltaEvent;
import io.agentscope.core.event.ToolResultEndEvent;
import io.agentscope.core.event.UserConfirmResultEvent;
import io.agentscope.core.message.ContentBlock;
import io.agentscope.core.message.Msg;
import io.agentscope.core.message.MsgRole;
import io.agentscope.core.message.ToolResultBlock;
import io.agentscope.core.message.ToolUseBlock;
import io.agentscope.core.middleware.ModelCallInput;
import io.agentscope.core.model.ChatResponse;
import io.agentscope.core.state.AgentState;
import io.agentscope.core.util.JsonUtils;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Predicate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.Disposable;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;

/** Per-execution ordered acceptance and acknowledged checkpoints. Buffer retained on failure. */
public final class InvocationRecorder {
    public static final String CONTEXT_KEY = "agentscope.journal.recorder";
    public static final String PARENT_KEY = "agentscope.journal.parent";

    /**
     * Metadata key carrying the journal sequence assigned to the source event or chunk. The value
     * is assigned when the event is appended and becomes committed on the next flush, so consumers
     * must not assume the committed head already covers it.
     */
    public static final String SESSION_SEQ_KEY = "agentscope.session.seq";

    /**
     * Metadata key carrying the sequence of the event a frame belongs to. One model chunk can
     * produce several agent events that share one sequence; only the last frame carries {@link
     * #SESSION_SEQ_KEY} as the cursor, so a consumer advances the cursor once the whole event has
     * been delivered.
     */
    public static final String SESSION_SOURCE_SEQ_KEY = "agentscope.session.sourceSeq";

    private final AtomicBoolean exporting = new AtomicBoolean();
    private final AtomicBoolean exportRequested = new AtomicBoolean();

    /**
     * Consecutive export drain failures. A parked (WAITING) turn produces no further commits, so
     * dropping the request after one failure would leave the projection behind until the next
     * resume; redrive with backoff instead, then park the demand for the next trigger.
     */
    private final AtomicInteger exportFailures = new AtomicInteger();

    /** A backoff redrive is already waiting; further failures must not stack another one. */
    private final AtomicBoolean exportRetryScheduled = new AtomicBoolean();

    private static final int EXPORT_MAX_RETRIES = 5;
    private static final Duration LEASE = Duration.ofMinutes(2);

    /**
     * Events per commit. The Durable journal append accepts at most 1000 entries, so a fast stream
     * must flush before that; otherwise the whole batch is rejected as an invalid commit.
     */
    private static final int COMMIT_BATCH = 900;

    /**
     * Journal events between periodic checkpoints. Recovery replays from the latest checkpoint, so
     * this bounds the replay cost regardless of how sparse the semantic boundaries are.
     */
    private static final int CHECKPOINT_EVERY = 500;

    private final ThreadJournal log;
    private final ThreadJournal.Writer writer;
    private final String runId;
    private final String turnId;
    private final List<JournalEvent> pending = new ArrayList<>();
    private long durableSeq;
    private long lastAppendedSeq;
    private int pendingBytes;

    /** Last committed state snapshot; periodic checkpoints repeat it at a later sequence. */
    private String lastStateJson;

    private int eventsSinceCheckpoint;

    /** Identity of the last checkpoint written, chained through {@code parentCheckpointId}. */
    private String lastCheckpointId;

    private Throwable failure;
    private boolean closed;
    private RunOutcome resultOutcome;
    private String resultJson;
    private String stepId;
    private String stepPhase;
    private String stepSource;
    private String interruptedStep;
    private AgentExecutionPosition executionPosition = new AgentExecutionPosition(0, 0);
    private AgentExecutionPosition previousPosition;
    private final ReentrantLock writerLock = new ReentrantLock();
    private final AtomicBoolean renewing = new AtomicBoolean();
    private long acceptedVersion;
    private long flushedVersion;
    private Mono<Void> flushing;
    private Disposable delayedFlush;
    private final Map<String, String> actionIds = new ConcurrentHashMap<>();
    private final Map<String, String> messageModelCalls = new ConcurrentHashMap<>();

    /** Model call that produced the assistant message currently being captured. */
    private String activeModelCallId;

    private String previousState;
    private String pendingModelCallId;
    private String previousPendingModelCallId;
    private String modelAnswerId;
    private String previousModelAnswerId;
    private final String modelContinuationTurnId;
    private List<String> previousMessages = List.of();
    private final Set<String> recordedMessages = new HashSet<>();
    private final Set<String> inputMessages = new HashSet<>();
    private final Disposable heartbeat;
    private final JournalProjection initial;
    private final JournalExporter exporter;
    private static final Logger LOGGER = LoggerFactory.getLogger(InvocationRecorder.class);

    public InvocationRecorder(ThreadJournal log, String turnId) {
        this(log, turnId, null);
    }

    public InvocationRecorder(ThreadJournal log, String turnId, JournalExportSink sink) {
        this(log, turnId, UUID.randomUUID().toString(), sink);
    }

    public InvocationRecorder(
            ThreadJournal log, String turnId, String runId, JournalExportSink sink) {
        this.runId = Objects.requireNonNull(runId, "runId");
        if (runId.isBlank() || (turnId != null && turnId.isBlank()))
            throw new IllegalArgumentException("Run and turn IDs must not be blank");
        this.exporter = sink == null ? null : new JournalExporter(log, sink);
        this.log = log;
        this.turnId = turnId;
        this.writer = log.acquire(runId, LEASE);
        try {
            var history = new InvocationHistory(turnId);
            var seed = log.projectionSeed();
            if (seed != null) history.seedFrom(seed);
            initial =
                    JournalProjection.read(
                            log,
                            seed,
                            event -> {
                                if (runId.equals(event.executionRunId()))
                                    throw new JournalException(
                                            "Run ID already used; prepare a new execution to"
                                                    + " resume");
                                history.accept(event);
                                if ("state/checkpoint".equals(event.type())
                                        && event.data().get("checkpointId") instanceof String id)
                                    lastCheckpointId = id;
                                for (var message : ThreadHistory.messages(log, event))
                                    recordedMessages.add(message.getId());
                            });
            if (seed != null) {
                // The seeded projection skipped the historical events that carried these ids.
                if (initial.restore() != null)
                    for (var message : initial.restore().getContext())
                        recordedMessages.add(message.getId());
                for (var id : seed.messageIds()) recordedMessages.add(id);
                if (seed.checkpointId() != null) lastCheckpointId = seed.checkpointId();
            }
            // The gap is journal-wide, not per-invocation: without this, short invocations
            // that append fewer than CHECKPOINT_EVERY events would let the interval grow
            // unbounded across invocations.
            eventsSinceCheckpoint = (int) Math.min(Integer.MAX_VALUE, log.checkpointGap());
            if (initial.stateJson() != null) lastStateJson = initial.stateJson();
            durableSeq = initial.asOfSeq();
            if (!initial.uncertainToolCalls().isEmpty())
                throw new JournalException(
                        "Explicit reconciliation required for unknown tool outcomes: "
                                + initial.uncertainToolCalls());
            previousState = initial.stateJson();
            pendingModelCallId = history.pendingModelCallId;
            previousPendingModelCallId = pendingModelCallId;
            modelAnswerId = history.modelAnswerId;
            previousModelAnswerId = modelAnswerId;
            modelContinuationTurnId = history.modelContinuationTurnId;
            boolean continuing = history.continues(initial);
            interruptedStep = continuing ? history.interruptedStep : null;
            if (continuing && initial.executionPosition() != null) {
                executionPosition = initial.executionPosition();
                previousPosition = executionPosition;
            }
            if (previousState != null) previousMessages = messageJson(initial.restore());
        } catch (RuntimeException e) {
            log.release(writer);
            throw e;
        }
        // Lease renewal is independent of dirty data and never runs on model-request workers.
        heartbeat =
                JournalSchedulers.timer()
                        .schedulePeriodically(this::renewLater, 30, 30, TimeUnit.SECONDS);
    }

    /** Reads committed invocation boundaries; absent Turn IDs never establish continuity. */
    private static final class InvocationHistory {
        private final String turnId;
        private String latestRun;
        private String latestTurn;
        private boolean finished;
        private String interruptedStep;
        private String pendingModelCallId;
        private String modelAnswerId;
        private String modelContinuationTurnId;

        private InvocationHistory(String turnId) {
            this.turnId = turnId;
        }

        /**
         * Restores the history view from a complete seed instead of replaying its prefix.
         */
        private void seedFrom(ThreadJournal.ProjectionSeed seed) {
            this.latestRun = seed.latestRun();
            this.latestTurn = seed.latestTurn();
            this.finished = seed.finished();
            this.interruptedStep = seed.interruptedStep();
            this.pendingModelCallId = seed.pendingModelCallId();
            this.modelAnswerId = seed.modelAnswerId();
            this.modelContinuationTurnId = seed.modelContinuationTurnId();
        }

        private void accept(JournalEvent event) {
            var data = event.data();
            if (Set.of("state/initialized", "state/restored").contains(event.type())) {
                latestRun = null;
                latestTurn = null;
                interruptedStep = null;
                finished = true;
                pendingModelCallId = null;
                modelAnswerId = null;
                modelContinuationTurnId = null;
            }
            if ("state/checkpoint".equals(event.type())) {
                pendingModelCallId = (String) data.get("pendingModelCallId");
                modelAnswerId = (String) data.get("modelAnswerId");
                modelContinuationTurnId = event.turnId();
            }
            if ("run/start".equals(event.type())) {
                if (turnId == null && (finished || event.turnId() != null)) interruptedStep = null;
                latestRun = event.executionRunId();
                latestTurn = event.turnId();
                finished = false;
            }
            boolean belongs =
                    turnId != null
                            ? turnId.equals(event.turnId())
                            : latestRun != null
                                    && latestTurn == null
                                    && latestRun.equals(event.executionRunId());
            if (!belongs) return;
            if ("step/start".equals(event.type())) interruptedStep = (String) data.get("stepId");
            if ("step/end".equals(event.type())
                    && Set.of("completed", "continued").contains(data.get("status")))
                interruptedStep = null;
            if ("run/end".equals(event.type())
                    && Objects.equals(latestRun, event.executionRunId())) {
                finished =
                        Set.of("completed", "cancelled").contains(data.get("status"))
                                || "MAX_ITERATIONS".equals(data.get("reason"))
                                || "ALL_TOOLS_DENIED".equals(data.get("reason"));
                if (turnId == null && finished) interruptedStep = null;
            }
        }

        private boolean continues(JournalProjection projection) {
            return turnId != null
                    ? turnId.equals(projection.positionTurnId())
                    : latestRun != null
                            && latestTurn == null
                            && !finished
                            && latestRun.equals(projection.positionRunId());
        }
    }

    private void renewLater() {
        synchronized (this) {
            if (closed || failure != null || !renewing.compareAndSet(false, true)) return;
        }
        try {
            JournalSchedulers.leases()
                    .schedule(
                            () -> {
                                try {
                                    if (!writerLock.tryLock())
                                        return; // A commit already validates/renews this writer.
                                    try {
                                        synchronized (this) {
                                            if (closed || failure != null) return;
                                        }
                                        log.renew(writer, LEASE);
                                    } finally {
                                        writerLock.unlock();
                                    }
                                } catch (Throwable error) {
                                    failed(error);
                                } finally {
                                    renewing.set(false);
                                }
                            });
        } catch (RuntimeException rejected) {
            renewing.set(false);
            failed(rejected);
        }
    }

    private synchronized void failed(Throwable error) {
        if (failure == null) failure = error;
    }

    // Called under the short recorder monitor; at most one delayed dirty notification exists.
    private void scheduleFlush() {
        if (delayedFlush != null) return;
        delayedFlush =
                JournalSchedulers.timer()
                        .schedule(
                                () -> {
                                    synchronized (this) {
                                        delayedFlush = null;
                                        if (closed || failure != null || pending.isEmpty()) return;
                                    }
                                    flush().subscribe(ignored -> {}, this::failed);
                                },
                                1,
                                TimeUnit.SECONDS);
    }

    private void cancelDelayedFlush() {
        if (delayedFlush != null) delayedFlush.dispose();
        delayedFlush = null;
    }

    public static InvocationRecorder from(RuntimeContext rc) {
        return rc != null && rc.get(CONTEXT_KEY) instanceof InvocationRecorder recorder
                ? recorder
                : null;
    }

    /** Parent completion is accepted only while that parent's writer is still active. */
    public void recordIfOpen(String type, Object payload) {
        writerLock.lock();
        try {
            synchronized (this) {
                if (closed) return;
            }
            recordNow(type, payload);
        } finally {
            writerLock.unlock();
        }
    }

    public Set<String> acceptedMessageIds() {
        return Set.copyOf(recordedMessages);
    }

    /**
     * Returns the sequence assigned to the most recently appended event, committed or not.
     *
     * @return the last assigned sequence, or {@code 0} when nothing was appended yet
     */
    public synchronized long lastAppendedSeq() {
        return lastAppendedSeq;
    }

    public JournalProjection initial() {
        return initial;
    }

    /**
     * Seeds an empty main Thread from state written by an AgentScope 2.0 AgentStateStore. The
     * baseline is committed with the invocation start, so a crash cannot leave a partial import.
     */
    public synchronized void importBaseline(AgentState state, String source, long sourceVersion) {
        Objects.requireNonNull(state, "state");
        Objects.requireNonNull(source, "source");
        if (initial.stateJson() != null
                || pending.stream()
                        .anyMatch(
                                event ->
                                        event.type().equals("migration/baseline")
                                                || event.type().equals("state/initialized")))
            throw new JournalException("Thread already has a state baseline");
        append(
                "migration/baseline",
                Map.of(
                        "stateJson",
                        state.toJson(),
                        "source",
                        source,
                        "sourceVersion",
                        sourceVersion));
    }

    public String runId() {
        return runId;
    }

    public String turnId() {
        return turnId;
    }

    /** The active Step, or null outside a recorded reasoning/acting/finalization boundary. */
    public synchronized String stepId() {
        return stepId;
    }

    public synchronized long durableSeq() {
        return durableSeq;
    }

    private void check() {
        if (closed) throw new JournalException("Session recorder closed");
        if (failure != null) throw new JournalException("Session persistence failed", failure);
    }

    public synchronized long append(String type, Object payload) {
        return append(type, payload, true);
    }

    /**
     * Publishes a presentation preview without recording it. Token-level chunks and deltas are not
     * recoverable facts: the committed message carries the full text, and a reconnect resumes the
     * current Step from the in-process live buffer.
     */
    public synchronized long liveOnly(String type, Object payload) {
        check();
        payload = prepare(type, payload);
        String json = JsonUtils.getJsonCodec().toJson(typedPayload(payload));
        var event =
                new JournalEvent(
                        JournalEvent.SCHEMA_VERSION,
                        UUID.randomUUID().toString(),
                        Math.max(1, lastAppendedSeq),
                        System.currentTimeMillis(),
                        type,
                        runId,
                        turnId,
                        false,
                        json);
        JournalEventTypes.validate(event);
        try {
            log.live(event);
        } catch (RuntimeException ignored) {
            // Best effort; a failed preview must never break recording.
        }
        return lastAppendedSeq;
    }

    private Object prepare(String type, Object payload) {
        if (payload instanceof Map<?, ?> data) {
            if (type.equals("model/chunk") && data.get("chunk") instanceof ChatResponse chunk)
                messageModelCalls.put(chunk.getId(), String.valueOf(data.get("modelCallId")));
            Object message = data.get("message");
            String messageId =
                    message instanceof Msg msg
                            ? msg.getId()
                            : message instanceof Map<?, ?> map
                                    ? String.valueOf(map.get("id"))
                                    : null;
            if (messageId != null && messageModelCalls.containsKey(messageId)) {
                var enriched = new LinkedHashMap<String, Object>();
                data.forEach((key, value) -> enriched.put(String.valueOf(key), value));
                enriched.put("modelCallId", messageModelCalls.get(messageId));
                payload = enriched;
            }
        }
        if (stepId != null && payload instanceof Map<?, ?> data) {
            var scoped = new LinkedHashMap<String, Object>();
            data.forEach((key, value) -> scoped.put(String.valueOf(key), value));
            scoped.putIfAbsent("stepId", stepId);
            payload = scoped;
        }
        return payload;
    }

    public synchronized long append(String type, Object payload, boolean required) {
        check();
        payload = prepare(type, payload);
        String json = JsonUtils.getJsonCodec().toJson(typedPayload(payload));
        int byteLength = json.getBytes(StandardCharsets.UTF_8).length;
        if (pendingBytes + byteLength > 16 * 1024 * 1024)
            throw new JournalException("Thread pending buffer exhausted");
        long seq = durableSeq + pending.size() + 1;
        var accepted =
                new JournalEvent(
                        JournalEvent.SCHEMA_VERSION,
                        UUID.randomUUID().toString(),
                        seq,
                        System.currentTimeMillis(),
                        type,
                        runId,
                        turnId,
                        required,
                        json);
        JournalEventTypes.validate(accepted);
        pending.add(accepted);
        pendingBytes += byteLength;
        acceptedVersion++;
        // Publish only after the event is really pending: a validation or buffer failure must not
        // leave a cursor pointing at a record that does not exist.
        lastAppendedSeq = seq;
        scheduleFlush();
        if (pending.size() >= COMMIT_BATCH) {
            // A burst can outrun the timer; commit what is buffered instead of exceeding the
            // journal append limit on the next flush.
            flush().subscribe(ignored -> {}, this::failed);
        }
        // Presentation runs at the model's own pace instead of the batched commit: a hosted
        // journal forwards the delta now and only records it for durability.
        try {
            log.live(accepted);
        } catch (RuntimeException ignored) {
            // Best effort; a failed preview must never break recording.
        }
        // A step boundary is a safe recovery point: checkout never crosses an unfinished step,
        // so a seeded replay still sees the step that was in progress.
        if ("step/end".equals(type) && lastStateJson != null) {
            appendCheckpoint(lastStateJson, "step_boundary");
        }
        if (!"state/checkpoint".equals(type)
                && lastStateJson != null
                && ++eventsSinceCheckpoint >= CHECKPOINT_EVERY) {
            eventsSinceCheckpoint = 0;
            // Repeat the last state at this later position: the payload is content-addressed, so
            // an unchanged snapshot costs a reference, and recovery replays at most this window.
            String checkpointId = UUID.randomUUID().toString();
            append(
                    "state/checkpoint",
                    checkpointData(lastStateJson, "periodic", checkpointId, lastCheckpointId));
            lastCheckpointId = checkpointId;
        }
        return seq;
    }

    // Map<String, Object> erases polymorphic block types in Jackson. Preserve their discriminator
    // before freezing native payloads, including action results and external tool requests.
    private static Object typedPayload(Object value) {
        if (value instanceof ContentBlock block)
            return JsonUtils.getJsonCodec()
                    .fromJson(JsonUtils.getJsonCodec().toJson(block), Map.class);
        if (value instanceof Map<?, ?> map) {
            var copy = new LinkedHashMap<Object, Object>();
            map.forEach((key, item) -> copy.put(key, typedPayload(item)));
            return copy;
        }
        if (value instanceof List<?> list)
            return list.stream().map(InvocationRecorder::typedPayload).toList();
        return value;
    }

    public Mono<Void> flush() {
        return flushOn(JournalSchedulers.commits());
    }

    private Mono<Void> flushOn(Scheduler scheduler) {
        return Mono.defer(
                () -> {
                    long target;
                    synchronized (this) {
                        check();
                        target = acceptedVersion;
                    }
                    return flushThrough(target, scheduler);
                });
    }

    private Mono<Void> flushThrough(long target, Scheduler scheduler) {
        Mono<Void> active;
        synchronized (this) {
            check();
            if (flushing == null) {
                var identity = new AtomicReference<Mono<Void>>();
                var work =
                        Mono.<Void>fromRunnable(this::flushNow)
                                .subscribeOn(scheduler)
                                .doOnSuccess(ignored -> clearFlush(identity.get()))
                                .doOnError(
                                        error -> {
                                            failed(error);
                                            clearFlush(identity.get());
                                        })
                                // One cancelled observer must not cancel another observer's durable
                                // barrier.
                                .cache();
                identity.set(work);
                flushing = work;
            }
            active = flushing;
        }
        return active.then(
                Mono.defer(
                        () -> {
                            synchronized (this) {
                                // A later close/failure cannot revoke an acknowledged prefix.
                                if (flushedVersion >= target) return Mono.empty();
                                check();
                            }
                            return flushThrough(target, scheduler);
                        }));
    }

    private synchronized void clearFlush(Mono<Void> identity) {
        if (flushing == identity) flushing = null;
    }

    /** Blocking boundary for synchronous state and tool integrations; remote IO never holds the recorder state monitor. */
    public void flushNow() {
        writerLock.lock();
        try {
            // A fast stream can buffer more than the Durable journal append limit (1000) between
            // flushes. Commit fixed-size prefixes instead of sending the whole buffer, which the
            // schema rejects as an invalid commit.
            while (true) {
                List<JournalEvent> batch;
                long expected;
                synchronized (this) {
                    check();
                    cancelDelayedFlush();
                    if (pending.isEmpty()) {
                        // Publish the barrier under the same monitor that proved the buffer is
                        // empty; an append after this point must not be marked as flushed.
                        flushedVersion = acceptedVersion;
                        break;
                    }
                    batch = List.copyOf(pending.subList(0, Math.min(COMMIT_BATCH, pending.size())));
                    expected = durableSeq;
                }
                String identity = UUID.randomUUID().toString();
                log.renew(writer, LEASE);
                var head = log.commit(writer, identity, expected, batch);
                synchronized (this) {
                    durableSeq = head.seq();
                    pending.subList(0, batch.size()).clear();
                    // Hosted logs may discard diagnostic events. Rebase only the uncommitted
                    // suffix.
                    pendingBytes = 0;
                    for (int i = 0; i < pending.size(); i++) {
                        var event = pending.get(i);
                        pending.set(
                                i,
                                new JournalEvent(
                                        event.schemaVersion(),
                                        event.eventId(),
                                        durableSeq + i + 1,
                                        event.occurredAt(),
                                        event.type(),
                                        event.executionRunId(),
                                        event.turnId(),
                                        event.required(),
                                        event.payloadJson()));
                        pendingBytes += event.payloadJson().getBytes(StandardCharsets.UTF_8).length;
                    }
                }
                exportCommitted();
            }
        } catch (RuntimeException error) {
            failed(error);
            throw new JournalException("Failed to commit session prefix", error);
        } finally {
            writerLock.unlock();
        }
    }

    private void exportCommitted() {
        if (exporter == null) return;
        exportRequested.set(true);
        if (!exporting.compareAndSet(false, true)) return;
        try {
            JournalSchedulers.maintenance().schedule(this::drainExport);
        } catch (RuntimeException rejected) {
            // A rejected/closed scheduler must not latch exporting forever: every later commit
            // would then only set the demand and return, stalling projection permanently. Redrive
            // through the timer scheduler (independent of maintenance) so the demand is consumed
            // even if this was the last commit (e.g. close()).
            exporting.set(false);
            LOGGER.warn("Committed session export schedule rejected: {}", rejected.toString());
            if (exportRetryScheduled.compareAndSet(false, true)) {
                try {
                    JournalSchedulers.timer()
                            .schedule(
                                    () -> {
                                        exportRetryScheduled.set(false);
                                        exportCommitted();
                                    },
                                    1,
                                    TimeUnit.SECONDS);
                } catch (RuntimeException timerRejected) {
                    exportRetryScheduled.set(false);
                    LOGGER.warn(
                            "Committed session export redrive rejected: {}",
                            timerRejected.toString());
                }
            }
        }
    }

    private void drainExport() {
        long startNanos = System.nanoTime();
        boolean giveUp = false;
        try {
            // A commit that arrives while a drain is running must not be dropped: keep
            // draining until no request is left.
            drainLoop();
            // Push whatever the sink buffered (e.g. a parked turn's tail below the last
            // flush boundary). This is the asynchronous counterpart of the close path: the
            // backend report must never wait for projection export, so this runs here and
            // not under the recorder lock.
            exporter.flush();
            exportFailures.set(0);
            long elapsedMs = (System.nanoTime() - startNanos) / 1_000_000L;
            if (elapsedMs > 5000) {
                // Attribution for parked-turn latency: a slow drain here delays nothing on the
                // completion path (it is async), but it tells us the projection is the
                // bottleneck when the history lags the live stream.
                LOGGER.warn("Committed session export took {}ms", elapsedMs);
            }
        } catch (RuntimeException error) {
            // The while-loop above already consumed this round's demand. A parked (WAITING)
            // turn produces no further commits, so without a redrive the projection would lag
            // until the next resume. Redrive with backoff; a concurrent commit still redrives
            // immediately through the finally block below, and the delayed task degrades to a
            // cheap no-op drain then.
            int failures = exportFailures.incrementAndGet();
            if (failures <= EXPORT_MAX_RETRIES && exportRetryScheduled.compareAndSet(false, true)) {
                long delaySecs = 1L << Math.min(failures, 5);
                LOGGER.warn(
                        "Committed session export failed (attempt {}), retrying in {}s: {}",
                        failures,
                        delaySecs,
                        error.toString());
                try {
                    JournalSchedulers.timer()
                            .schedule(
                                    () -> {
                                        exportRetryScheduled.set(false);
                                        exportRequested.set(true);
                                        exportCommitted();
                                    },
                                    delaySecs,
                                    TimeUnit.SECONDS);
                } catch (RuntimeException rejected) {
                    exportRetryScheduled.set(false);
                    LOGGER.warn("Committed session export retry rejected: {}", rejected.toString());
                }
            } else if (failures > EXPORT_MAX_RETRIES) {
                LOGGER.warn(
                        "Committed session export gave up after {} attempts;"
                                + " scheduling a slow redrive: {}",
                        failures,
                        error.toString());
                // drainLoop() consumed this round's demand. Keeping only the flag would strand
                // the tail when the turn is closed/parked and produces no further commit. Arrange
                // a low-frequency redrive so eventual delivery does not depend on a later commit,
                // while giveUp stops the finally block from spinning immediately.
                exportFailures.set(0);
                exportRequested.set(true);
                giveUp = true;
                if (exportRetryScheduled.compareAndSet(false, true)) {
                    try {
                        JournalSchedulers.timer()
                                .schedule(
                                        () -> {
                                            exportRetryScheduled.set(false);
                                            exportRequested.set(true);
                                            exportCommitted();
                                        },
                                        60,
                                        TimeUnit.SECONDS);
                    } catch (RuntimeException rejected) {
                        exportRetryScheduled.set(false);
                        // No scheduler left to consume the demand (shutdown in progress). Keeping
                        // it pending would strand a flag nobody can drain; clear it explicitly.
                        exportRequested.set(false);
                        LOGGER.warn(
                                "Committed session export slow redrive rejected: {}",
                                rejected.toString());
                    }
                }
            }
        } finally {
            exporting.set(false);
            if (!giveUp && exportRequested.get()) exportCommitted();
        }
    }

    /** Explicit acknowledged boundary for existing synchronous domain mutation code. */
    public void recordNow(String type, Object payload) {
        writerLock.lock();
        try {
            append(type, payload);
            flushNow();
        } finally {
            writerLock.unlock();
        }
    }

    /** Reads a durable domain fact, never an in-flight buffer. */
    public Optional<JournalEvent> findLast(String type, Predicate<JournalEvent> predicate) {
        long cursor = 0;
        JournalEvent found = null;
        for (var event : log.scan(0, log.head().seq()))
            if (event.type().equals(type) && predicate.test(event)) found = event;
        return Optional.ofNullable(found);
    }

    public void actionStarted(String toolCallId, String actionId) {
        actionIds.put(toolCallId, actionId);
    }

    public String actionId(String toolCallId) {
        return actionIds.getOrDefault(toolCallId, "");
    }

    public Mono<Void> record(String type, Object payload) {
        return Mono.defer(
                () -> {
                    append(type, payload);
                    return flush();
                });
    }

    public synchronized void captureState(AgentState state, String reason) {
        check();
        // A checkpoint from another thread must never be written here: restoring it would bind
        // that state to this thread and drop the real conversation.
        String expectedThread = log.threadId();
        String actualThread = state.getThreadId();
        if (expectedThread != null
                && actualThread != null
                && !expectedThread.equals(actualThread)) {
            LOGGER.warn(
                    "Native checkpoint identity mismatch: expected={} actual={} session={}"
                            + " context={} reason={}",
                    expectedThread,
                    actualThread,
                    state.getSessionId(),
                    state.getContext().size(),
                    reason,
                    new IllegalStateException("checkpoint identity mismatch"));
            // Never persist another thread's state: a restore would bind it to this thread and
            // silently discard the real conversation.
            return;
        }
        String json = state.toJson();
        if (json.equals(previousState)
                && executionPosition.equals(previousPosition)
                && Objects.equals(pendingModelCallId, previousPendingModelCallId)
                && Objects.equals(modelAnswerId, previousModelAnswerId)
                && state.getContext().stream()
                        .allMatch(message -> recordedMessages.contains(message.getId()))) {
            // No write needed, but the periodic check still needs a snapshot to repeat.
            lastStateJson = json;
            return;
        }
        var messages = messageJson(state);
        int prefix = 0;
        while (prefix < previousMessages.size()
                && prefix < messages.size()
                && previousMessages.get(prefix).equals(messages.get(prefix))) prefix++;
        if (prefix < previousMessages.size())
            append(
                    "context/replaced",
                    Map.of(
                            "reason",
                            reason,
                            "messages",
                            state.getContext(),
                            "previousAsOfSeq",
                            durableSeq));
        for (int i = 0; i < messages.size(); i++) {
            Msg message = state.getContext().get(i);
            if (recordedMessages.contains(message.getId())) continue;
            if (inputMessages.contains(message.getId()))
                append("input/applied", Map.of("inputId", message.getId()));
            String type =
                    message.hasContentBlocks(ToolResultBlock.class)
                            ? "tool/result"
                            : message.getRole() == MsgRole.ASSISTANT
                                    ? "message/assistant"
                                    : message.getRole() == MsgRole.SYSTEM
                                            ? "message/system"
                                            : "message/user";
            var messagePayload = new LinkedHashMap<String, Object>();
            messagePayload.put("message", message);
            if (message.getRole() == MsgRole.ASSISTANT && activeModelCallId != null)
                messagePayload.put("modelCallId", activeModelCallId);
            append(type, messagePayload);
            recordedMessages.add(message.getId());
            for (ToolUseBlock use : message.getContentBlocks(ToolUseBlock.class))
                append(
                        "tool/requested",
                        Map.of(
                                "messageId",
                                message.getId(),
                                "toolCallId",
                                use.getId(),
                                "call",
                                use));
        }
        var current = JsonUtils.getJsonCodec().fromJson(json, Map.class);
        var old =
                previousState == null
                        ? Map.of()
                        : JsonUtils.getJsonCodec().fromJson(previousState, Map.class);
        for (String field : List.of("tasks_context", "plan_mode_context", "permission_context")) {
            Object value = current.get(field);
            if (value != null && !Objects.equals(value, old.get(field)))
                append(
                        field.equals("tasks_context")
                                ? "task/changed"
                                : field.equals("plan_mode_context")
                                        ? "plan/changed"
                                        : "permission/changed",
                        Map.of("state", value));
        }
        String checkpointId = UUID.randomUUID().toString();
        append("state/checkpoint", checkpointData(json, reason, checkpointId, lastCheckpointId));
        lastCheckpointId = checkpointId;
        lastStateJson = json;
        eventsSinceCheckpoint = 0;
        previousState = json;
        previousPosition = executionPosition;
        previousPendingModelCallId = pendingModelCallId;
        previousModelAnswerId = modelAnswerId;
        previousMessages = messages;
    }

    private void appendCheckpoint(String json, String reason) {
        String checkpointId = UUID.randomUUID().toString();
        append("state/checkpoint", checkpointData(json, reason, checkpointId, lastCheckpointId));
        lastCheckpointId = checkpointId;
        lastStateJson = json;
        eventsSinceCheckpoint = 0;
    }

    private Map<String, Object> checkpointData(
            String json, String reason, String checkpointId, String parentCheckpointId) {
        var data =
                new LinkedHashMap<String, Object>(
                        Map.of(
                                "projectorVersion",
                                1,
                                "stateJson",
                                json,
                                "reason",
                                reason,
                                "executionPosition",
                                executionPosition));
        if (pendingModelCallId != null) data.put("pendingModelCallId", pendingModelCallId);
        if (modelAnswerId != null) data.put("modelAnswerId", modelAnswerId);
        // LangGraph-style chain: a checkpoint knows its predecessor, so a branch can be traced.
        data.put("checkpointId", checkpointId);
        if (parentCheckpointId != null) data.put("parentCheckpointId", parentCheckpointId);
        return data;
    }

    /** Native progress is committed with state, never inferred from Run/Step counts. */
    public synchronized AgentExecutionPosition executionPosition() {
        return executionPosition;
    }

    /** The host may provide a position before execution starts. */
    public synchronized void executionPosition(AgentExecutionPosition position) {
        if (stepId != null) throw new JournalException("Execution has already started");
        executionPosition = Objects.requireNonNull(position);
    }

    private static List<String> messageJson(AgentState state) {
        return state.getContext().stream().map(m -> JsonUtils.getJsonCodec().toJson(m)).toList();
    }

    /** Acknowledged checkpoint for synchronous callers already inside this execution. */
    public void checkpointNow(AgentState state, String reason) {
        writerLock.lock();
        try {
            captureState(state, reason);
            flushNow();
        } finally {
            writerLock.unlock();
        }
    }

    /** Commits a recovery-critical fact with its state, even when state capture deduplicates. */
    public void checkpointedRecordNow(
            AgentState state, String reason, String type, Object payload) {
        writerLock.lock();
        try {
            synchronized (this) {
                captureState(state, reason);
                boolean checkpoint =
                        pending.stream().anyMatch(event -> "state/checkpoint".equals(event.type()));
                append(type, payload);
                if (!checkpoint) appendCheckpoint(state.toJson(), reason);
            }
            flushNow();
        } finally {
            writerLock.unlock();
        }
    }

    public Mono<Void> checkpoint(AgentState state, String reason) {
        return Mono.defer(
                () -> {
                    synchronized (this) {
                        captureState(state, reason);
                    }
                    return flush();
                });
    }

    public Mono<Void> start(List<Msg> input, AgentState state) {
        return Mono.defer(
                () -> {
                    boolean pendingBaseline =
                            pending.stream()
                                    .anyMatch(
                                            event ->
                                                    event.type().equals("migration/baseline")
                                                            || event.type()
                                                                    .equals("state/initialized"));
                    if (initial.stateJson() == null && !pendingBaseline)
                        append(
                                "state/initialized",
                                Map.of("stateJson", state.toJson(), "coverage", "baseline_only"));
                    if (!initial.activeRuns().isEmpty())
                        append(
                                "recovery/applied",
                                Map.of(
                                        "interruptedRuns",
                                        initial.activeRuns(),
                                        "sourceSeq",
                                        initial.asOfSeq()));
                    append(
                            "run/start",
                            Map.of("executionRunId", runId, "coverage", "adapter_chunks"));
                    if (input != null) for (var message : input) inputMessages.add(message.getId());
                    append("input/received", Map.of("messages", input == null ? List.of() : input));
                    // A crash before the first model boundary must recover this invocation's
                    // starting position, not counters from an earlier completed call.
                    appendCheckpoint(state.toJson(), "run_start");
                    return flush();
                });
    }

    public synchronized void step(int iteration) {
        executionPosition = new AgentExecutionPosition(iteration, Math.max(0, iteration - 1));
        startStep(iteration, "REASONING", stepId == null ? interruptedStep : null);
    }

    /** A logical decision has entered native state; transport retries do not call this again. */
    public synchronized void reasoningCompleted(int iteration) {
        reasoningCompleted(iteration, null);
    }

    /** Preserve a terminal model answer until this Run finishes. */
    public synchronized void reasoningCompleted(int iteration, Msg answer) {
        executionPosition = new AgentExecutionPosition(Math.addExact(iteration, 1), iteration);
        if (pendingModelCallId != null && answer != null) modelAnswerId = answer.getId();
        pendingModelCallId = null;
    }

    public synchronized String pendingModelCallId() {
        return pendingModelCallId;
    }

    /** Check ownership of a suspended model call before recording the next Run or its inputs. */
    public void verifyModelContinuation(boolean hasHost, List<Msg> input) {
        if (pendingModelCallId == null && modelAnswerId == null) return;
        if (!hasHost
                || turnId == null
                || !turnId.equals(modelContinuationTurnId)
                || input != null && !input.isEmpty())
            throw new JournalException(
                    "Thread requires a model continuation on Turn " + modelContinuationTurnId);
    }

    public Msg modelAnswer(AgentState state) {
        if (modelAnswerId == null) return null;
        return state.getContext().stream()
                .filter(message -> modelAnswerId.equals(message.getId()))
                .findFirst()
                .orElseThrow(() -> new JournalException("Missing model answer " + modelAnswerId));
    }

    /** A new Step in this Run continues the prior acting phase without another model decision. */
    public synchronized void resumeStep(int iteration) {
        executionPosition = new AgentExecutionPosition(Math.addExact(iteration, 1), iteration);
        startStep(iteration, "ACTING", interruptedStep);
    }

    /** Finalization continues the current Step, or starts a new continuation after recovery. */
    public synchronized void finalizationStep() {
        if (stepId == null) {
            startStep(executionPosition.reasoningIteration(), "FINALIZATION", interruptedStep);
        } else if (!"FINALIZATION".equals(stepPhase)) {
            stepPhase = "FINALIZATION";
            append("step/phase", stepData(null));
        }
    }

    private void startStep(int iteration, String phase, String source) {
        if (stepId != null) append("step/end", stepData("continued"));
        stepId = UUID.randomUUID().toString();
        stepPhase = phase;
        stepSource = source;
        var data = stepData(null);
        data.put("iteration", iteration);
        append("step/start", data);
    }

    public synchronized void actingStep() {
        if (stepId == null || "ACTING".equals(stepPhase)) return;
        stepPhase = "ACTING";
        append("step/phase", stepData(null));
    }

    private Map<String, Object> stepData(String status) {
        var data = new LinkedHashMap<String, Object>();
        data.put("stepId", stepId);
        data.put("phase", stepPhase);
        data.put("resumedFromStepId", stepSource);
        if (status != null) data.put("status", status);
        return data;
    }

    public synchronized void result(Msg result) {
        if (result != null) resultJson = JsonUtils.getJsonCodec().toJson(result);
        resultOutcome = RunOutcome.fromResult(result);
    }

    public Mono<Void> finish(AgentState state, String status) {
        return Mono.defer(
                        () -> {
                            synchronized (this) {
                                RunOutcome invocation =
                                        "completed".equals(status) && resultOutcome != null
                                                ? resultOutcome
                                                : new RunOutcome(
                                                        RunOutcome.Status.fromValue(status), null);
                                if (invocation.status() == RunOutcome.Status.COMPLETED) {
                                    pendingModelCallId = null;
                                    modelAnswerId = null;
                                }
                                captureState(state, "run_" + status);
                                String terminal = invocation.status().value();
                                if (resultJson != null && !terminal.equals("suspended"))
                                    append(
                                            "run/output",
                                            Map.of(
                                                    "message",
                                                    JsonUtils.getJsonCodec()
                                                            .fromJson(resultJson, Map.class),
                                                    "status",
                                                    terminal.equals("completed")
                                                            ? "completed"
                                                            : "incomplete"));
                                Map<String, Object> outcome = new LinkedHashMap<>();
                                outcome.put("status", terminal);
                                outcome.put("reason", invocation.reason());
                                if (stepId != null) {
                                    append("step/end", stepData(terminal));
                                    stepId = null;
                                }
                                append("run/end", outcome);
                            }
                            return flush();
                        })
                .then(Mono.<Void>fromRunnable(this::close).subscribeOn(JournalSchedulers.commits()))
                .onErrorResume(
                        error ->
                                Mono.<Void>fromRunnable(this::close)
                                        .subscribeOn(JournalSchedulers.commits())
                                        .then(Mono.error(error)));
    }

    public void close() {
        writerLock.lock();
        try {
            synchronized (this) {
                if (closed) return;
                closed = true;
                heartbeat.dispose();
                cancelDelayedFlush();
            }
            // Hand the tail to the async drain instead of pushing it synchronously: the
            // backend completion report must not wait for projection export (a slow drain
            // here stalls the turn's terminal frame by minutes). Retries and the next
            // commit still guarantee delivery.
            exportCommitted();
            try {
                log.release(writer);
            } catch (RuntimeException error) {
                synchronized (this) {
                    if (failure == null) throw error;
                }
            }
        } finally {
            writerLock.unlock();
        }
    }

    private void drainLoop() {
        while (exportRequested.compareAndSet(true, false)) exporter.drain();
    }

    /** Capture only runtime facts that are not already captured at the model/tool boundary. */
    /**
     * Captures the event and tags it with the journal sequence it produced. AG-UI replay uses the
     * tag as its cursor; events that only carry facts already recorded elsewhere (for example a
     * terminal event after {@code run/end}) stay uncursored and are followed through the journal.
     */
    public void observe(AgentEvent event) {
        long before = lastAppendedSeq();
        observe0(event);
        long after = lastAppendedSeq();
        if (after > before) {
            // A live frame only shares the source sequence so a broadcaster can order its tail.
            // Cursors belong to committed replay frames; a live frame never advances them.
            event.withMetadataEntry(SESSION_SOURCE_SEQ_KEY, after);
        }
    }

    /** Marks an event as the replay boundary of the record that was just appended. */
    private void observe0(AgentEvent event) {
        // A forwarded child's requests belong to its own journal, never the parent's inbox.
        if (event.getExecution() != null && !runId.equals(event.getExecution().runId())) return;
        if (event.getSource() != null && !event.getSource().isBlank()) return;
        if (event instanceof ThinkingBlockDeltaEvent delta) {
            if (delta.getDelta() != null && !delta.getDelta().isEmpty())
                liveOnly(
                        "presentation/thinking",
                        Map.of(
                                "replyId", delta.getReplyId(),
                                "blockId", delta.getBlockId(),
                                "text", delta.getDelta()));
            return;
        }
        if (event instanceof TextBlockDeltaEvent delta) {
            if (delta.getDelta() != null && !delta.getDelta().isEmpty())
                liveOnly(
                        "presentation/text",
                        Map.of(
                                "replyId", delta.getReplyId(),
                                "blockId", delta.getBlockId(),
                                "text", delta.getDelta()));
            return;
        }
        if (event instanceof ToolCallDeltaEvent delta) {
            if (delta.getDelta() != null && !delta.getDelta().isEmpty()) {
                var data = new LinkedHashMap<String, Object>();
                data.put("replyId", delta.getReplyId());
                data.put("toolCallId", delta.getToolCallId());
                if (delta.getToolCallName() != null) data.put("name", delta.getToolCallName());
                data.put("text", delta.getDelta());
                liveOnly("presentation/tool_arguments", data);
            }
            return;
        }
        if (event instanceof ToolResultEndEvent result) {
            append(
                    "presentation/tool_result",
                    Map.of(
                            "toolCallId",
                            result.getToolCallId(),
                            "status",
                            result.getState().name()));
            return;
        }
        if (event instanceof RequireUserConfirmEvent confirmation) {
            for (var call : confirmation.getToolCalls())
                append(
                        "interaction/requested",
                        Map.of("requestId", call.getId(), "kind", "confirmation", "call", call));
            return;
        }
        if (event instanceof RequireExternalExecutionEvent external) {
            // A delayed flush must not publish a partial model action to the execution host.
            synchronized (this) {
                int start = pending.size();
                int bytes = pendingBytes;
                long version = acceptedVersion;
                try {
                    for (var call : external.getToolCalls())
                        append(
                                "interaction/requested",
                                Map.of(
                                        "requestId",
                                        call.getId(),
                                        "kind",
                                        "external_execution",
                                        "call",
                                        call));
                } catch (RuntimeException invalid) {
                    pending.subList(start, pending.size()).clear();
                    pendingBytes = bytes;
                    acceptedVersion = version;
                    throw invalid;
                }
            }
            return;
        }
        if (event instanceof ExternalExecutionResultEvent external) {
            for (var result : external.getToolResults())
                append(
                        "interaction/resolved",
                        Map.of(
                                "requestId",
                                result.getId(),
                                "kind",
                                "external_execution",
                                "result",
                                result));
            return;
        }
        if (event instanceof UserConfirmResultEvent confirmed) {
            for (var result : confirmed.getConfirmResults())
                append(
                        "interaction/resolved",
                        Map.of(
                                "requestId",
                                result.getToolCall().getId(),
                                "kind",
                                "confirmation",
                                "result",
                                result));
            return;
        }

        String type =
                switch (event.getType().name()) {
                    case "REQUEST_STOP" -> "run/stop_requested";
                    case "REQUIRE_USER_CONFIRM", "REQUIRE_EXTERNAL_EXECUTION" ->
                            "interaction/requested";
                    case "USER_CONFIRM_RESULT", "EXTERNAL_EXECUTION_RESULT" ->
                            "interaction/resolved";
                    case "HINT_BLOCK" -> "presentation/hint";
                    case "SUBAGENT_EXPOSED" -> "presentation/hint";
                    default -> null;
                };
        if (event instanceof CustomEvent custom) {
            type =
                    switch (custom.getName()) {
                        case "context_build" -> "context/build";
                        case "task_verification" -> "verification/result";
                        case "action_observation" -> null;
                        default -> "extension/" + custom.getName();
                    };
        }
        if (type != null) append(type, Map.of("event", event), !type.startsWith("extension/"));
    }

    public Mono<Void> prepareModel(
            ModelCallInput input, String callId, String purpose, AgentState state) {
        return prepareModel(input, callId, purpose, state, false);
    }

    Mono<Void> prepareModelHandoff(
            ModelCallInput input, String callId, String purpose, AgentState state) {
        return prepareModel(input, callId, purpose, state, true);
    }

    private Mono<Void> prepareModel(
            ModelCallInput input,
            String callId,
            String purpose,
            AgentState state,
            boolean handoff) {
        return Mono.defer(
                () -> {
                    synchronized (this) {
                        if (handoff) pendingModelCallId = callId;
                        captureState(state, "before_model");
                        activeModelCallId = callId;
                        var payload = new LinkedHashMap<String, Object>();
                        payload.put("modelCallId", callId);
                        payload.put("purpose", purpose);
                        payload.put("iteration", executionPosition.reasoningIteration());
                        payload.put("model", input.model().getModelName());
                        payload.put("messages", input.messages());
                        payload.put("tools", input.tools());
                        payload.put("options", input.options());
                        append("request/prepared", payload);
                        append(
                                "model/dispatch",
                                Map.of("modelCallId", callId, "attemptId", callId));
                    }
                    return flush();
                });
    }
}
