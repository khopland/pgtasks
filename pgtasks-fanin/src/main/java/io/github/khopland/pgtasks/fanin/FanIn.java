package io.github.khopland.pgtasks.fanin;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.UnaryOperator;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.engine.TaskObserver;
import io.github.khopland.pgtasks.engine.extension.BatchListener;
import io.github.khopland.pgtasks.engine.extension.CompletionHook;
import io.github.khopland.pgtasks.engine.extension.Extension;
import io.github.khopland.pgtasks.engine.extension.ExtensionContext;
import io.github.khopland.pgtasks.engine.extension.ExtensionData;
import io.github.khopland.pgtasks.engine.extension.OperatorView;
import io.github.khopland.pgtasks.engine.extension.PushHook;
import io.github.khopland.pgtasks.spi.ExtensionEntry;
import io.github.khopland.pgtasks.spi.StoreTransaction;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Event-driven fan-in barriers built on {@link PushHook}, {@link CompletionHook}, and
 * {@link ExtensionData}: zero polling and zero extra schema tables.
 *
 * <p>Register one or more join rules with {@link #builder()}:
 * <pre>{@code
 * FanIn fanIn = FanIn.builder()
 *     .join("invoice-lines", LINE_ITEMS, MERGE_INVOICE,
 *           summary -> new MergeRequest(summary.barrierKey(), summary.allSucceeded()))
 *     .join("shipment", PARCELS, SHIP, summary -> new Ship(summary.barrierKey()), join -> join
 *           .barrierKeyOf(FanIn.prefixBefore(":"))
 *           .failurePolicy(FailurePolicy.failFast(CANCEL_SHIPMENT, summary -> new Cancel(summary.barrierKey()))))
 *     .build();
 * }</pre>
 *
 * <p>When fanning out child tasks in a transaction or handler, mark the batch with
 * {@link #batch(String, List, BiFunction)} (which sets the {@value #BARRIER_HEADER} and
 * {@value #EXPECTED_HEADER} headers) and push them to the child topic. {@code PushHook} opens the
 * barrier atomically inside the push transaction. As each child task finishes, {@code CompletionHook}
 * advances the barrier inside the completion transaction; when the join's {@link FailurePolicy} says
 * the barrier is done, the barrier is cleared and the join (or failure) task is pushed atomically in
 * that same completion transaction via {@link ExtensionContext#tasks(StoreTransaction)}.
 *
 * <p>Open barriers are exposed through the {@code fan-in} {@link OperatorView} in the Actuator
 * endpoint and dashboard, with operator actions to trigger a join early or discard a stuck barrier.
 */
public final class FanIn implements Extension {

    /** Header naming the barrier key when pushing a fan-out batch. */
    public static final String BARRIER_HEADER = "pgtasks-fanin-barrier";

    /** Header giving the total expected child count when opening a barrier via a push. */
    public static final String EXPECTED_HEADER = "pgtasks-fanin-expected";

    /** Optional header naming a specific rule when multiple rules watch the same child topic. */
    public static final String RULE_HEADER = "pgtasks-fanin-rule";

    /**
     * The name a header had up to 0.4.0. Still read, so tasks pushed before an upgrade join their
     * barriers, and still written by {@link #batch}, so nodes not yet upgraded in a rolling upgrade
     * see the children that upgraded nodes push. Both go in the release after next.
     */
    private static String legacy(String name) {
        return switch (name) {
            case BARRIER_HEADER -> "pgtasks.fanin.barrier";
            case EXPECTED_HEADER -> "pgtasks.fanin.expected";
            case RULE_HEADER -> "pgtasks.fanin.rule";
            default -> throw new IllegalArgumentException("Not a fan-in header: " + name);
        };
    }

    /** A header by its name, or by the name it had up to 0.4.0. */
    static @Nullable String header(Map<String, String> headers, String name) {
        String value = headers.get(name);
        return value != null ? value : headers.get(legacy(name));
    }

    /** Sets a header under its name and, for nodes not yet upgraded, under the name it had up to 0.4.0. */
    private static <P> Creation<P> withHeader(Creation<P> creation, String name, String value) {
        return creation.withHeader(name, value).withHeader(legacy(name), value);
    }

    private static final Pattern RULE_NAME = Pattern.compile("[a-zA-Z0-9._-]+");
    private static final String BARRIER_PREFIX = "b/";
    private static final Logger LOGGER = LoggerFactory.getLogger(FanIn.class);

    private final Map<String, Rule<?>> rulesByName;
    private final Map<String, List<Rule<?>>> rulesByChildTopic;
    private final @Nullable Duration barrierTtl;
    private final List<Installed> installed = new CopyOnWriteArrayList<>();

    private FanIn(List<Rule<?>> rules, @Nullable Duration barrierTtl) {
        Map<String, Rule<?>> byName = new LinkedHashMap<>();
        Map<String, List<Rule<?>>> byTopic = new LinkedHashMap<>();
        for (Rule<?> rule : rules) {
            if (byName.putIfAbsent(rule.name(), rule) != null) {
                throw new IllegalArgumentException("Duplicate FanIn rule name: " + rule.name());
            }
            byTopic.computeIfAbsent(rule.childTopic().name(), ignored -> new ArrayList<>()).add(rule);
        }
        this.rulesByName = Map.copyOf(byName);
        Map<String, List<Rule<?>>> immutableByTopic = new LinkedHashMap<>();
        byTopic.forEach((k, v) -> immutableByTopic.put(k, List.copyOf(v)));
        this.rulesByChildTopic = Map.copyOf(immutableByTopic);
        this.barrierTtl = barrierTtl;
    }

    /** Starts building a {@link FanIn} extension. */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Convenience extractor returning the substring of a child identifier before the last
     * occurrence of {@code delimiter}, or {@code null} if absent. For example,
     * {@code prefixBefore(":")} extracts {@code "order-42"} from {@code "order-42:item-3"}.
     */
    public static Function<String, @Nullable String> prefixBefore(String delimiter) {
        Objects.requireNonNull(delimiter, "delimiter");
        if (delimiter.isEmpty()) {
            throw new IllegalArgumentException("delimiter must not be empty");
        }
        return identifier -> {
            int idx = identifier.lastIndexOf(delimiter);
            return idx > 0 ? identifier.substring(0, idx) : null;
        };
    }

    /**
     * Marks a list of child items as a fan-out batch for {@code barrierKey}, setting
     * {@value #BARRIER_HEADER} on every creation (so header-based rules need not encode the barrier
     * key in the task identifier) and {@value #EXPECTED_HEADER} on the first creation so
     * {@link PushHook} opens the barrier atomically in the push transaction.
     */
    public static <I, P> List<Creation<P>> batch(String barrierKey, List<I> items, BiFunction<I, Integer, Creation<P>> mapper) {
        Objects.requireNonNull(barrierKey, "barrierKey");
        if (barrierKey.isBlank() || barrierKey.contains("/")) {
            throw new IllegalArgumentException("barrierKey must be non-blank and must not contain '/': " + barrierKey);
        }
        Objects.requireNonNull(items, "items");
        Objects.requireNonNull(mapper, "mapper");
        if (items.isEmpty()) {
            throw new IllegalArgumentException("A fan-out batch must contain at least one item");
        }
        List<Creation<P>> result = new ArrayList<>(items.size());
        String expected = Integer.toString(items.size());
        for (int i = 0; i < items.size(); i++) {
            Creation<P> creation = withHeader(Objects.requireNonNull(mapper.apply(items.get(i), i), "mapper returned null"),
                BARRIER_HEADER, barrierKey);
            if (i == 0) {
                creation = withHeader(creation, EXPECTED_HEADER, expected);
            }
            result.add(creation);
        }
        return List.copyOf(result);
    }

    @Override
    public String name() {
        return "FanIn";
    }

    @Override
    public void install(ExtensionContext context) {
        Installed instance = new Installed(context);
        context.pushHook(instance::onPush);
        context.completionHook(instance::onCompletion);
        context.onStart(() -> installed.add(instance));
        context.onStop(() -> installed.remove(instance));
        context.operatorView(instance.view());
    }

    /** Opens (or ensures) a barrier programmatically outside of a {@link #batch} push. */
    public void open(String ruleName, String barrierKey, int expected) {
        Rule<?> rule = requireRule(ruleName);
        validateBarrierKey(barrierKey);
        if (expected < 1) {
            throw new IllegalArgumentException("expected must be at least 1, not " + expected);
        }
        Installed instance = requireInstalled();
        instance.context.transact("Opening fan-in barrier " + ruleName + "/" + barrierKey, tx -> {
            instance.openBarrier(tx, rule, barrierKey, expected);
            return null;
        });
    }

    /** Lists all currently open barriers, ordered by rule and barrier key. */
    public List<BarrierStatus> barriers() {
        return requireInstalled().listBarriers();
    }

    /**
     * Pushes a barrier's join task immediately, with a {@link JoinSummary} of what its children
     * have done so far ({@link JoinSummary.Reason#TRIGGERED}), and removes the open barrier.
     * Returns false if not open.
     */
    public boolean triggerNow(String ruleName, String barrierKey) {
        Rule<?> rule = requireRule(ruleName);
        return requireInstalled().triggerNow(rule, barrierKey);
    }

    /** Discards an open barrier without pushing its join task. Returns false if not open. */
    public boolean discard(String ruleName, String barrierKey) {
        requireRule(ruleName);
        return requireInstalled().discard(ruleName, barrierKey);
    }

    private Rule<?> requireRule(String ruleName) {
        Rule<?> rule = rulesByName.get(Objects.requireNonNull(ruleName, "ruleName"));
        if (rule == null) {
            throw new IllegalArgumentException("Unknown FanIn rule '" + ruleName + "'");
        }
        return rule;
    }

    private Installed requireInstalled() {
        if (installed.isEmpty()) {
            throw new IllegalStateException("FanIn extension is not installed in a running engine");
        }
        return installed.getFirst();
    }

    private static void validateBarrierKey(String barrierKey) {
        Objects.requireNonNull(barrierKey, "barrierKey");
        if (barrierKey.isBlank() || barrierKey.contains("/")) {
            throw new IllegalArgumentException("barrierKey must be non-blank and must not contain '/': " + barrierKey);
        }
    }

    private static String storageKey(String ruleName, String barrierKey) {
        return BARRIER_PREFIX + ruleName + "/" + barrierKey;
    }

    /** How a child's completion counts toward its barrier. */
    enum ChildState {
        /** Not finished: retrying, unavailable, delayed, suspended, or in the dead letters. */
        PENDING,
        /** Finished as succeeded or filtered. */
        SUCCEEDED,
        /** Finished any other way: discarded, cancelled, expired, or a finishing result added later. */
        UNSUCCESSFUL
    }

    /**
     * How a child's result counts; see {@link FailurePolicy}. Non-finishing results are listed, and
     * any other result is a finish, so a finishing result the engine adds later (as it added
     * {@code EXPIRED}) counts as unsuccessful without a change here.
     */
    static ChildState classify(BatchListener.Completed task) {
        TaskObserver.Result result = task.result();
        if (result == TaskObserver.Result.SUCCEEDED || result == TaskObserver.Result.FILTERED) {
            return ChildState.SUCCEEDED;
        }
        if (task.failure() != BatchListener.Failure.NONE) {
            // It failed as it ran: it is retried, or waits in the dead letters to be revived or discarded.
            return ChildState.PENDING;
        }
        return switch (result) {
            case SUSPENDED, DELAYED, UNAVAILABLE, RETRYING, DEAD_LETTERED -> ChildState.PENDING;
            default -> ChildState.UNSUCCESSFUL;
        };
    }

    /** Builds a {@link FanIn} extension with one or more join rules. */
    public static final class Builder {

        private final List<Rule<?>> rules = new ArrayList<>();
        private @Nullable Duration barrierTtl;

        private Builder() {
        }

        /**
         * Sets an optional TTL for open barriers in {@code extension_data}, refreshed as child
         * tasks complete. Abandoned barriers expire automatically and are swept by housekeeping.
         * Omit (or pass null) to keep open barriers until completed or explicitly discarded.
         */
        public Builder barrierTtl(@Nullable Duration barrierTtl) {
            if (barrierTtl != null && !barrierTtl.isPositive()) {
                throw new IllegalArgumentException("barrierTtl must be positive, not " + barrierTtl);
            }
            this.barrierTtl = barrierTtl;
            return this;
        }

        /**
         * Registers a fan-in rule with the default options: reads the barrier key from the
         * {@value FanIn#BARRIER_HEADER} header set by {@link FanIn#batch}, and under
         * {@link FailurePolicy#countTerminal()} pushes the join task to {@code joinTopic} once every
         * expected child has finished, with the barrier key as its identifier and the payload
         * {@code joinPayload} builds from the barrier's {@link JoinSummary}.
         */
        public <J> Builder join(String ruleName, TopicRef<?> childTopic, TopicRef<J> joinTopic,
                                Function<JoinSummary, J> joinPayload) {
            return join(ruleName, childTopic, joinTopic, joinPayload, options -> { });
        }

        /**
         * Registers a fan-in rule as {@link #join(String, TopicRef, TopicRef, Function)} does, with
         * {@code options} choosing how the barrier key is found and the {@link FailurePolicy}.
         */
        public <J> Builder join(String ruleName, TopicRef<?> childTopic, TopicRef<J> joinTopic,
                                Function<JoinSummary, J> joinPayload, Consumer<JoinOptions> options) {
            Objects.requireNonNull(ruleName, "ruleName");
            if (ruleName.isBlank() || !RULE_NAME.matcher(ruleName).matches()) {
                throw new IllegalArgumentException("Invalid FanIn rule name '" + ruleName + "'");
            }
            JoinOptions configured = new JoinOptions();
            Objects.requireNonNull(options, "options").accept(configured);
            rules.add(new Rule<>(
                ruleName,
                Objects.requireNonNull(childTopic, "childTopic"),
                Objects.requireNonNull(joinTopic, "joinTopic"),
                configured.barrierKeyOf,
                Objects.requireNonNull(joinPayload, "joinPayload"),
                configured.policy));
            return this;
        }

        /** Builds the immutable {@link FanIn} extension. */
        public FanIn build() {
            if (rules.isEmpty()) {
                throw new IllegalStateException("FanIn requires at least one join rule");
            }
            return new FanIn(rules, barrierTtl);
        }
    }

    /** A join rule's options; see {@link Builder#join(String, TopicRef, TopicRef, Function, Consumer)}. */
    public static final class JoinOptions {

        private Function<BatchListener.Completed, @Nullable String> barrierKeyOf = completed -> header(completed.headers(), BARRIER_HEADER);
        private FailurePolicy policy = FailurePolicy.countTerminal();

        private JoinOptions() {
        }

        /**
         * Extracts the barrier key from each child's identifier (such as
         * {@link FanIn#prefixBefore(String)}) instead of reading the {@value FanIn#BARRIER_HEADER}
         * header; a null or blank key means the child belongs to no barrier.
         */
        public JoinOptions barrierKeyOf(Function<String, @Nullable String> barrierKeyOf) {
            Objects.requireNonNull(barrierKeyOf, "barrierKeyOf");
            this.barrierKeyOf = completed -> barrierKeyOf.apply(completed.identifier());
            return this;
        }

        /** What the join does when a child finishes without succeeding; {@link FailurePolicy#countTerminal()} by default. */
        public JoinOptions failurePolicy(FailurePolicy policy) {
            this.policy = Objects.requireNonNull(policy, "policy");
            return this;
        }
    }

    private record Rule<J>(
        String name,
        TopicRef<?> childTopic,
        TopicRef<J> joinTopic,
        Function<BatchListener.Completed, @Nullable String> barrierKeyOf,
        Function<JoinSummary, J> joinPayload,
        FailurePolicy policy
    ) {
        void pushJoin(ExtensionContext context, StoreTransaction tx, JoinSummary summary,
                      @Nullable Long parentId, @Nullable Long rootId) {
            J payload = joinPayload.apply(summary);
            Creation<J> creation = Creation.of(summary.barrierKey(), payload)
                .withDedupKey("fanin:" + name + ":" + summary.barrierKey());
            context.tasks(tx, parentId, rootId).push(joinTopic, Insertion.APPEND, List.of(creation));
        }

        /** What a barrier in this state does now: stays open, joins, or fails. */
        JoinSummary.@Nullable Reason decide(BarrierState state) {
            return switch (policy.kind()) {
                case WAIT -> state.succeeded() >= state.expected() ? JoinSummary.Reason.COMPLETED : null;
                case COUNT_TERMINAL -> state.finished() >= state.expected() ? JoinSummary.Reason.COMPLETED : null;
                case FAIL_FAST -> state.unsuccessful() > 0 ? JoinSummary.Reason.FAILED_FAST
                    : state.succeeded() >= state.expected() ? JoinSummary.Reason.COMPLETED : null;
            };
        }
    }

    /** One completion batch's children of one barrier. */
    private static final class Delta {
        int succeeded;
        final Map<String, Integer> unsuccessful = new TreeMap<>();
        BarrierState.@Nullable FirstFailure firstFailure;
        BatchListener.@Nullable Completed firstFailureTask;
        BatchListener.@Nullable Completed lastTask;

        void add(BatchListener.Completed task, ChildState state) {
            lastTask = task;
            if (state == ChildState.SUCCEEDED) {
                succeeded++;
                return;
            }
            unsuccessful.merge(task.result().name(), 1, Integer::sum);
            if (firstFailure == null) {
                firstFailure = new BarrierState.FirstFailure(task.taskId(), task.result().name(), task.identifier());
                firstFailureTask = task;
            }
        }
    }

    private final class Installed {

        private final ExtensionContext context;
        private final ExtensionData data;

        Installed(ExtensionContext context) {
            this.context = context;
            this.data = context.data();
        }

        void onPush(PushHook.Pushing push) throws SQLException {
            List<Rule<?>> rules = rulesByChildTopic.get(push.topic().name());
            if (rules == null) {
                return;
            }
            for (Creation<?> creation : push.tasks()) {
                String barrierKey = header(creation.headers(), BARRIER_HEADER);
                String expectedRaw = header(creation.headers(), EXPECTED_HEADER);
                if (barrierKey == null || expectedRaw == null) {
                    continue;
                }
                validateBarrierKey(barrierKey);
                int expected = Integer.parseInt(expectedRaw.trim());
                if (expected < 1) {
                    throw new IllegalArgumentException(EXPECTED_HEADER + " must be at least 1, not " + expected);
                }
                String requestedRule = header(creation.headers(), RULE_HEADER);
                for (Rule<?> rule : rules) {
                    if (requestedRule == null || requestedRule.equals(rule.name())) {
                        openBarrier(push.transaction(), rule, barrierKey, expected);
                    }
                }
            }
        }

        void openBarrier(StoreTransaction tx, Rule<?> rule, String barrierKey, int expected) throws SQLException {
            String key = storageKey(rule.name(), barrierKey);
            Instant now = context.clock().instant();
            String encoded = BarrierState.opened(expected, now).encode();
            if (barrierTtl != null) {
                data.putIf(tx, key, 0L, encoded, barrierTtl);
            } else {
                data.putIf(tx, key, 0L, encoded);
            }
        }

        void onCompletion(CompletionHook.Completing batch) throws SQLException {
            List<Rule<?>> rules = rulesByChildTopic.get(batch.topic().name());
            if (rules == null) {
                return;
            }
            for (Rule<?> rule : rules) {
                // Sorted by barrier key so multi-barrier completion batches lock rows in a deterministic order.
                Map<String, Delta> deltas = new TreeMap<>();
                for (BatchListener.Completed task : batch.tasks()) {
                    ChildState state = classify(task);
                    if (state == ChildState.PENDING) {
                        continue;
                    }
                    String barrierKey = rule.barrierKeyOf().apply(task);
                    if (barrierKey != null && !barrierKey.isBlank()) {
                        deltas.computeIfAbsent(barrierKey, ignored -> new Delta()).add(task, state);
                    }
                }
                for (Map.Entry<String, Delta> entry : deltas.entrySet()) {
                    advance(batch.transaction(), rule, entry.getKey(), entry.getValue());
                }
            }
        }

        private void advance(StoreTransaction tx, Rule<?> rule, String barrierKey, Delta delta) throws SQLException {
            String key = storageKey(rule.name(), barrierKey);
            // The barrier as it closes, if this completion closes it; set by the last run of the updater.
            AtomicReference<@Nullable BarrierState> closed = new AtomicReference<>();
            AtomicReference<JoinSummary.@Nullable Reason> reason = new AtomicReference<>();
            UnaryOperator<@Nullable String> updater = current -> {
                closed.set(null);
                reason.set(null);
                if (current == null) {
                    return null; // not open (never opened, already closed, discarded or expired): ignore the child
                }
                BarrierState next = BarrierState.decode(key, current)
                    .plus(delta.succeeded, delta.unsuccessful, delta.firstFailure);
                JoinSummary.Reason decided = rule.decide(next);
                if (decided != null) {
                    closed.set(next);
                    reason.set(decided);
                    return null; // delete the closed barrier atomically
                }
                return next.encode();
            };
            if (barrierTtl != null) {
                data.update(tx, key, barrierTtl, updater);
            } else {
                data.update(tx, key, updater);
            }
            BarrierState state = closed.get();
            JoinSummary.Reason decided = reason.get();
            if (state == null || decided == null) {
                return;
            }
            JoinSummary summary = state.summary(rule.name(), barrierKey, decided);
            if (decided == JoinSummary.Reason.FAILED_FAST) {
                FailurePolicy.Failure<?> failure = Objects.requireNonNull(rule.policy().failure(), "failure");
                // The child that failed the barrier, or (for a failure recorded before) the last child counted now.
                BatchListener.Completed trigger = delta.firstFailureTask != null ? delta.firstFailureTask : delta.lastTask;
                failure.push(context, tx, rule.name(), summary, parentOf(trigger), rootOf(trigger));
                LOGGER.debug("FanIn barrier {}/{} failed fast; pushed failure task to {}", rule.name(), barrierKey, failure.topic().name());
            } else {
                rule.pushJoin(context, tx, summary, parentOf(delta.lastTask), rootOf(delta.lastTask));
                LOGGER.debug("FanIn barrier {}/{} completed; pushed join task to {}", rule.name(), barrierKey, rule.joinTopic().name());
            }
        }

        private static @Nullable Long parentOf(BatchListener.@Nullable Completed trigger) {
            return trigger == null ? null : trigger.taskId();
        }

        private static @Nullable Long rootOf(BatchListener.@Nullable Completed trigger) {
            return trigger == null ? null : (trigger.rootId() != null ? trigger.rootId() : trigger.taskId());
        }

        List<BarrierStatus> listBarriers() {
            List<ExtensionEntry> entries = context.transact("Listing fan-in barriers", tx -> data.list(tx, BARRIER_PREFIX));
            List<BarrierStatus> statuses = new ArrayList<>();
            for (ExtensionEntry entry : entries) {
                String rest = entry.key().substring(BARRIER_PREFIX.length());
                int slash = rest.indexOf('/');
                if (slash < 1 || slash >= rest.length() - 1) {
                    continue;
                }
                String ruleName = rest.substring(0, slash);
                String barrierKey = rest.substring(slash + 1);
                Rule<?> rule = rulesByName.get(ruleName);
                if (rule == null) {
                    continue;
                }
                BarrierState stored = BarrierState.decode(entry.key(), entry.value());
                TopicRef<?> failureTopic = rule.policy().failureTopic();
                statuses.add(new BarrierStatus(rule.name(), barrierKey, rule.childTopic().name(), rule.joinTopic().name(),
                    rule.policy().kind(), failureTopic == null ? null : failureTopic.name(),
                    stored.expected(), stored.succeeded(), stored.unsuccessful(), stored.knownResults(), stored.createdAt()));
            }
            return List.copyOf(statuses);
        }

        boolean triggerNow(Rule<?> rule, String barrierKey) {
            String key = storageKey(rule.name(), barrierKey);
            return Boolean.TRUE.equals(context.transact("Triggering fan-in barrier " + rule.name() + "/" + barrierKey, tx -> {
                Optional<ExtensionEntry> existing = data.getForUpdate(tx, key);
                if (existing.isEmpty()) {
                    return false;
                }
                if (data.deleteIf(tx, key, existing.get().version())) {
                    BarrierState state = BarrierState.decode(key, existing.get().value());
                    rule.pushJoin(context, tx, state.summary(rule.name(), barrierKey, JoinSummary.Reason.TRIGGERED), null, null);
                    return true;
                }
                return false;
            }));
        }

        boolean discard(String ruleName, String barrierKey) {
            String key = storageKey(ruleName, barrierKey);
            return Boolean.TRUE.equals(context.transact("Discarding fan-in barrier " + ruleName + "/" + barrierKey,
                tx -> data.delete(tx, key)));
        }

        OperatorView view() {
            return new OperatorView() {
                @Override
                public String name() {
                    return "fan-in";
                }

                @Override
                public String title() {
                    return "Fan-in barriers";
                }

                @Override
                public String note() {
                    return "Open fan-in barriers waiting for child tasks to finish before pushing their join task. "
                        + "Policy wait counts only succeeded children; fail-fast pushes the failure task on the first "
                        + "unsuccessful child; count-terminal joins once every child has finished.";
                }

                @Override
                public List<Column> columns() {
                    return List.of(
                        Column.of("rule", "Rule", Column.Kind.CODE),
                        Column.of("barrier", "Barrier", Column.Kind.CODE),
                        Column.of("childTopic", "Child topic", Column.Kind.TOPIC),
                        Column.of("joinTopic", "Join topic", Column.Kind.TOPIC),
                        Column.of("policy", "Policy", Column.Kind.CODE),
                        Column.text("finished", "Finished"),
                        Column.text("succeeded", "Succeeded"),
                        Column.text("failed", "Failed"),
                        Column.of("created", "Opened", Column.Kind.TIME));
                }

                @Override
                public List<Row> rows() {
                    Map<String, Row> ordered = new TreeMap<>();
                    for (BarrierStatus status : listBarriers()) {
                        String rowKey = status.rule() + "/" + status.barrierKey();
                        Map<String, Object> values = new LinkedHashMap<>();
                        values.put("rule", status.rule());
                        values.put("barrier", status.barrierKey());
                        values.put("childTopic", status.childTopic());
                        values.put("joinTopic", status.joinTopic());
                        values.put("policy", status.failureTopic() == null
                            ? status.policy().label() : status.policy().label() + " -> " + status.failureTopic());
                        values.put("finished", status.finished() + " / " + status.expected());
                        values.put("succeeded", Integer.toString(status.succeeded()));
                        values.put("failed", failedText(status));
                        values.put("created", status.createdAt());
                        ordered.put(rowKey, new Row(rowKey, values, Set.of("trigger-now", "discard")));
                    }
                    return List.copyOf(ordered.values());
                }

                private String failedText(BarrierStatus status) {
                    if (status.unsuccessfulResults().isEmpty()) {
                        return Integer.toString(status.unsuccessful());
                    }
                    return status.unsuccessful() + " (" + status.unsuccessfulResults().entrySet().stream()
                        .map(e -> e.getKey().name().toLowerCase(Locale.ROOT) + " " + e.getValue())
                        .collect(Collectors.joining(", ")) + ")";
                }

                @Override
                public List<Action> actions() {
                    return List.of(
                        Action.of("trigger-now", "Trigger join",
                            "Push the join task immediately and close this barrier, even though not all child tasks have finished.",
                            rowKey -> {
                                String[] parts = splitRowKey(rowKey);
                                if (!triggerNow(requireRule(parts[0]), parts[1])) {
                                    throw new IllegalStateException("Barrier " + rowKey + " is no longer open");
                                }
                            }),
                        Action.of("discard", "Discard",
                            "Delete this open barrier without pushing its join task. This can't be undone.",
                            rowKey -> {
                                String[] parts = splitRowKey(rowKey);
                                if (!discard(parts[0], parts[1])) {
                                    throw new IllegalStateException("Barrier " + rowKey + " is no longer open");
                                }
                            }));
                }

                private String[] splitRowKey(String rowKey) {
                    int slash = rowKey.indexOf('/');
                    if (slash < 1 || slash >= rowKey.length() - 1) {
                        throw new IllegalArgumentException("Invalid barrier key: " + rowKey);
                    }
                    return new String[] {rowKey.substring(0, slash), rowKey.substring(slash + 1)};
                }
            };
        }
    }
}
