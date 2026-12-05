package io.github.khopland.pgtasks.fanin;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.regex.Pattern;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.TopicRef;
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
 *           FanIn.prefixBefore(":"),
 *           MergeRequest::new)
 *     .build();
 * }</pre>
 *
 * <p>When fanning out child tasks in a transaction or handler, mark the batch with
 * {@link #batch(String, List, BiFunction)} (which sets the {@value #BARRIER_HEADER} and
 * {@value #EXPECTED_HEADER} headers) and push them to the child topic. {@code PushHook} opens the
 * barrier atomically inside the push transaction. As each child task finishes ({@code SUCCEEDED} or
 * {@code FILTERED}), {@code CompletionHook} advances the barrier inside the completion transaction;
 * when the final child finishes, the barrier is cleared and the join task is pushed atomically in
 * that same completion transaction via {@link ExtensionContext#tasks(StoreTransaction)}.
 *
 * <p>Open barriers are exposed through the {@code fan-in} {@link OperatorView} in the Actuator
 * endpoint and dashboard, with operator actions to trigger a join early or discard a stuck barrier.
 */
public final class FanIn implements Extension {

    /** Header naming the barrier key when pushing a fan-out batch. */
    public static final String BARRIER_HEADER = "pgtasks.fanin.barrier";

    /** Header giving the total expected child count when opening a barrier via a push. */
    public static final String EXPECTED_HEADER = "pgtasks.fanin.expected";

    /** Optional header naming a specific rule when multiple rules watch the same child topic. */
    public static final String RULE_HEADER = "pgtasks.fanin.rule";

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
            Creation<P> creation = Objects.requireNonNull(mapper.apply(items.get(i), i), "mapper returned null")
                .withHeader(BARRIER_HEADER, barrierKey);
            if (i == 0) {
                creation = creation.withHeader(EXPECTED_HEADER, expected);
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

    /** Triggers a barrier's join task immediately and removes the open barrier. Returns false if not open. */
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
         * Registers a header-based fan-in rule: reads the barrier key from the
         * {@value FanIn#BARRIER_HEADER} header set by {@link FanIn#batch} (without requiring the
         * barrier key to be encoded in child identifiers), and pushes the join task to
         * {@code joinTopic} once all expected children succeed or are filtered.
         */
        public <J> Builder join(String ruleName, TopicRef<?> childTopic, TopicRef<J> joinTopic,
                                Function<String, J> joinPayload) {
            Objects.requireNonNull(ruleName, "ruleName");
            if (ruleName.isBlank() || !RULE_NAME.matcher(ruleName).matches()) {
                throw new IllegalArgumentException("Invalid FanIn rule name '" + ruleName + "'");
            }
            rules.add(new Rule<>(
                ruleName,
                Objects.requireNonNull(childTopic, "childTopic"),
                Objects.requireNonNull(joinTopic, "joinTopic"),
                completed -> completed.headers().get(BARRIER_HEADER),
                Objects.requireNonNull(joinPayload, "joinPayload")));
            return this;
        }

        /**
         * Registers a fan-in rule extracting the barrier key from each child's identifier: when
         * all expected tasks on {@code childTopic} sharing a barrier key finish ({@code SUCCEEDED}
         * or {@code FILTERED}), pushes a join task to {@code joinTopic} with that barrier key as
         * its identifier and payload built by {@code joinPayload}.
         */
        public <J> Builder join(String ruleName, TopicRef<?> childTopic, TopicRef<J> joinTopic,
                                Function<String, @Nullable String> barrierKeyOf,
                                Function<String, J> joinPayload) {
            Objects.requireNonNull(ruleName, "ruleName");
            if (ruleName.isBlank() || !RULE_NAME.matcher(ruleName).matches()) {
                throw new IllegalArgumentException("Invalid FanIn rule name '" + ruleName + "'");
            }
            Objects.requireNonNull(barrierKeyOf, "barrierKeyOf");
            rules.add(new Rule<>(
                ruleName,
                Objects.requireNonNull(childTopic, "childTopic"),
                Objects.requireNonNull(joinTopic, "joinTopic"),
                completed -> barrierKeyOf.apply(completed.identifier()),
                Objects.requireNonNull(joinPayload, "joinPayload")));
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

    private record Rule<J>(
        String name,
        TopicRef<?> childTopic,
        TopicRef<J> joinTopic,
        Function<BatchListener.Completed, @Nullable String> barrierKeyOf,
        Function<String, J> joinPayload
    ) {
        void pushJoin(ExtensionContext context, StoreTransaction tx, String barrierKey) {
            pushJoin(context, tx, barrierKey, null, null);
        }

        void pushJoin(ExtensionContext context, StoreTransaction tx, String barrierKey,
                      @Nullable Long parentId, @Nullable Long rootId) {
            J payload = joinPayload.apply(barrierKey);
            Creation<J> creation = Creation.of(barrierKey, payload)
                .withDedupKey("fanin:" + name + ":" + barrierKey);
            context.tasks(tx, parentId, rootId).push(joinTopic, Insertion.APPEND, List.of(creation));
        }
    }

    private record StoredBarrier(int expected, int completed, Instant createdAt) {
        String encode() {
            return expected + "," + completed + "," + createdAt.toEpochMilli();
        }

        static StoredBarrier decode(String key, String value) {
            String[] parts = value.split(",", -1);
            if (parts.length != 3) {
                throw new IllegalStateException("FanIn entry " + key + " is corrupted: " + value);
            }
            return new StoredBarrier(
                Integer.parseInt(parts[0]),
                Integer.parseInt(parts[1]),
                Instant.ofEpochMilli(Long.parseLong(parts[2])));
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
                String barrierKey = creation.headers().get(BARRIER_HEADER);
                String expectedRaw = creation.headers().get(EXPECTED_HEADER);
                if (barrierKey == null || expectedRaw == null) {
                    continue;
                }
                validateBarrierKey(barrierKey);
                int expected = Integer.parseInt(expectedRaw.trim());
                if (expected < 1) {
                    throw new IllegalArgumentException(EXPECTED_HEADER + " must be at least 1, not " + expected);
                }
                String requestedRule = creation.headers().get(RULE_HEADER);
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
            String encoded = new StoredBarrier(expected, 0, now).encode();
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
                Map<String, Integer> counts = new TreeMap<>();
                Map<String, BatchListener.Completed> lastTrigger = new LinkedHashMap<>();
                for (BatchListener.Completed task : batch.tasks()) {
                    if (!task.succeeded()) {
                        continue;
                    }
                    String barrierKey = rule.barrierKeyOf().apply(task);
                    if (barrierKey != null && !barrierKey.isBlank()) {
                        counts.merge(barrierKey, 1, Integer::sum);
                        lastTrigger.put(barrierKey, task);
                    }
                }
                for (Map.Entry<String, Integer> entry : counts.entrySet()) {
                    advance(batch.transaction(), rule, entry.getKey(), entry.getValue(), lastTrigger.get(entry.getKey()));
                }
            }
        }

        private void advance(StoreTransaction tx, Rule<?> rule, String barrierKey, int delta,
                             BatchListener.@Nullable Completed trigger) throws SQLException {
            String key = storageKey(rule.name(), barrierKey);
            AtomicBoolean fireJoin = new AtomicBoolean(false);
            java.util.function.UnaryOperator<@Nullable String> updater = current -> {
                fireJoin.set(false);
                if (current == null) {
                    return null;
                }
                StoredBarrier barrier = StoredBarrier.decode(key, current);
                int nextCompleted = barrier.completed() + delta;
                if (nextCompleted >= barrier.expected()) {
                    fireJoin.set(true);
                    return null; // delete the completed barrier atomically
                }
                return new StoredBarrier(barrier.expected(), nextCompleted, barrier.createdAt()).encode();
            };
            if (barrierTtl != null) {
                data.update(tx, key, barrierTtl, updater);
            } else {
                data.update(tx, key, updater);
            }
            if (fireJoin.get()) {
                Long parentId = trigger == null ? null : trigger.taskId();
                Long rootId = trigger == null ? null : (trigger.rootId() != null ? trigger.rootId() : trigger.taskId());
                rule.pushJoin(context, tx, barrierKey, parentId, rootId);
                LOGGER.debug("FanIn barrier {}/{} completed; pushed join task to {}", rule.name(), barrierKey, rule.joinTopic().name());
            }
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
                StoredBarrier stored = StoredBarrier.decode(entry.key(), entry.value());
                statuses.add(new BarrierStatus(rule.name(), barrierKey, rule.childTopic().name(), rule.joinTopic().name(),
                    stored.expected(), stored.completed(), stored.createdAt()));
            }
            return List.copyOf(statuses);
        }

        boolean triggerNow(Rule<?> rule, String barrierKey) {
            String key = storageKey(rule.name(), barrierKey);
            return Boolean.TRUE.equals(context.transact("Triggering fan-in barrier " + rule.name() + "/" + barrierKey, tx -> {
                Optional<ExtensionEntry> existing = data.get(tx, key);
                if (existing.isEmpty()) {
                    return false;
                }
                if (data.deleteIf(tx, key, existing.get().version())) {
                    rule.pushJoin(context, tx, barrierKey);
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
                    return "Open fan-in barriers waiting for child tasks to finish before pushing their join task.";
                }

                @Override
                public List<Column> columns() {
                    return List.of(
                        Column.of("rule", "Rule", Column.Kind.CODE),
                        Column.of("barrier", "Barrier", Column.Kind.CODE),
                        Column.of("childTopic", "Child topic", Column.Kind.TOPIC),
                        Column.of("joinTopic", "Join topic", Column.Kind.TOPIC),
                        Column.text("progress", "Progress"),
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
                        values.put("progress", status.completed() + " / " + status.expected());
                        values.put("created", status.createdAt());
                        ordered.put(rowKey, new Row(rowKey, values, Set.of("trigger-now", "discard")));
                    }
                    return List.copyOf(ordered.values());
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
