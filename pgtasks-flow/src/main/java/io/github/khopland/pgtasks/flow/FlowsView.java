package io.github.khopland.pgtasks.flow;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import io.github.khopland.pgtasks.engine.extension.OperatorView;

import org.jspecify.annotations.Nullable;

/**
 * The {@code flows} view: each workflow's runs by status, and the topics of workflows with runs
 * that need an operator marked so on the dashboard.
 */
final class FlowsView implements OperatorView {

    /** The statuses an operator has to act on. */
    private static final Set<RunStatus> NEED_OPERATOR = Set.of(RunStatus.STUCK, RunStatus.COMPENSATION_FAILED);

    private final Flows flows;

    FlowsView(Flows flows) {
        this.flows = flows;
    }

    @Override
    public String name() {
        return "flows";
    }

    @Override
    public String title() {
        return "Workflows";
    }

    @Override
    public String note() {
        return "Runs by status but completed. Finished runs are kept for flow.retention (30 days unless set per workflow topic). "
            + "Stuck runs and failed compensations wait for an operator in Workflow runs.";
    }

    @Override
    public List<Column> columns() {
        List<Column> columns = new ArrayList<>(List.of(Column.of("workflow", "Workflow", Column.Kind.CODE), Column.of("topic", "Topic",
            Column.Kind.TOPIC), Column.text("version", "Version")));
        for (RunStatus status : RunStatus.values()) {
            if (status != RunStatus.COMPLETED) {
                columns.add(Column.text(status.stored(), label(status)));
            }
        }
        return columns;
    }

    private static String label(RunStatus status) {
        String words = status.stored().replace('_', ' ');
        return Character.toUpperCase(words.charAt(0)) + words.substring(1);
    }

    @Override
    public List<Row> rows() {
        Map<String, Map<RunStatus, Long>> counts = byWorkflow();
        return flows.workflows().stream().map(registration -> {
            String workflow = registration.ref().name();
            Map<String, Object> values = new LinkedHashMap<>();
            values.put("workflow", workflow);
            values.put("topic", registration.ref().topicName());
            values.put("version", registration.options().version());
            counts.getOrDefault(workflow, Map.of()).forEach((status, runs) -> values.put(status.stored(), runs));
            return Row.of(workflow, values);
        }).toList();
    }

    private Map<String, Map<RunStatus, Long>> byWorkflow() {
        Map<String, Map<RunStatus, Long>> counts = new LinkedHashMap<>();
        for (Flows.StatusCount count : flows.counts()) {
            counts.computeIfAbsent(count.workflow(), workflow -> new EnumMap<>(RunStatus.class)).put(count.status(), count.runs());
        }
        return counts;
    }

    @Override
    public Map<String, TopicState> topics(Set<String> topics) {
        Map<String, TopicState> states = new LinkedHashMap<>();
        Map<String, Map<RunStatus, Long>> counts = null;
        for (WorkflowRegistration<?, ?> registration : flows.workflows()) {
            if (!topics.contains(registration.ref().topicName())) {
                continue;
            }
            if (counts == null) {
                counts = byWorkflow();
            }
            List<String> problems = new ArrayList<>();
            for (RunStatus status : NEED_OPERATOR) {
                long runs = counts.getOrDefault(registration.ref().name(), Map.of()).getOrDefault(status, 0L);
                if (runs > 0) {
                    problems.add(runs + " " + label(status).toLowerCase(java.util.Locale.ROOT));
                }
            }
            if (!problems.isEmpty()) {
                states.put(registration.ref().topicName(), TopicState.of(String.join(", ", problems.stream().sorted().toList())));
            }
        }
        return states;
    }

    @Override
    public @Nullable TopicState topic(String topic) {
        return topics(Set.of(topic)).get(topic);
    }

    /** The {@code flow-runs} view: runs that need an operator, then unfinished runs, with what operators can do to them. */
    static final class Runs implements OperatorView {

        /** The statuses listed, in this order, and how many runs of each at most. */
        private static final List<RunStatus> LISTED = List.of(RunStatus.STUCK, RunStatus.COMPENSATION_FAILED, RunStatus.FAILED,
            RunStatus.COMPENSATING, RunStatus.RUNNING, RunStatus.WAITING, RunStatus.PENDING);
        private static final int PER_STATUS = 25;
        private static final int ERROR_SHOWN = 300;

        private final Flows flows;
        private final Journal journal;

        Runs(Flows flows, Journal journal) {
            this.flows = flows;
            this.journal = journal;
        }

        @Override
        public String name() {
            return "flow-runs";
        }

        @Override
        public String title() {
            return "Workflow runs";
        }

        @Override
        public String note() {
            return "Stuck, failed and unfinished runs, the newest " + PER_STATUS + " of each status. Retry runs a stuck run again once its "
                + "code is fixed, a failed one from the step that failed; Terminate ends a run without compensating it. "
                + "Journal shows a run's journal in Workflow journal.";
        }

        @Override
        public List<Column> columns() {
            return List.of(Column.of("run", "Run", Column.Kind.CODE), Column.of("workflow", "Workflow", Column.Kind.CODE),
                Column.of("key", "Key", Column.Kind.CODE), Column.text("status", "Status"), Column.text("waiting", "Waiting for"),
                Column.of("wake", "Wakes", Column.Kind.TIME), Column.text("journal", "Events"), Column.of("updated", "Updated", Column.Kind.TIME),
                Column.of("error", "Error", Column.Kind.CODE));
        }

        @Override
        public List<Row> rows() {
            List<Row> rows = new ArrayList<>();
            for (RunStatus status : LISTED) {
                for (RunView run : flows.runs(RunQuery.all().withStatus(status), PER_STATUS)) {
                    Map<String, Object> values = new LinkedHashMap<>();
                    values.put("run", run.runId());
                    values.put("workflow", run.workflow());
                    values.put("key", run.runKey());
                    values.put("status", run.status().stored());
                    if (run.waitingFor() != null) {
                        values.put("waiting", run.waitingFor());
                    }
                    if (run.wakeAt() != null) {
                        values.put("wake", run.wakeAt());
                    }
                    values.put("journal", run.journalLength());
                    values.put("updated", run.updatedAt());
                    String error = run.error();
                    if (error != null) {
                        values.put("error", error.length() > ERROR_SHOWN ? error.substring(0, ERROR_SHOWN) + "…" : error);
                    }
                    rows.add(new Row(Long.toString(run.runId()), values, actions(run)));
                }
            }
            return rows;
        }

        private static Set<String> actions(RunView run) {
            Set<String> actions = new LinkedHashSet<>();
            actions.add("journal");
            if (!run.status().finished()) {
                actions.add("signal");
                actions.add("cancel");
                actions.add("terminate");
            }
            if (run.status() == RunStatus.STUCK || run.status() == RunStatus.FAILED || run.status() == RunStatus.COMPENSATION_FAILED) {
                actions.add("retry");
            }
            if (run.status() == RunStatus.COMPENSATION_FAILED) {
                actions.add("skip-compensation");
            }
            return actions;
        }

        @Override
        public List<Action> actions() {
            return List.of(
                Action.of("journal", "Journal", null, key -> journal.show(run(key).runId())),
                Action.withParameters("signal", "Signal", null, List.of(Parameter.required("name", "Signal"),
                    Parameter.required("payload", "Payload").withPlaceholder("{\"approved\": true}"), Parameter.optional("dedup", "Dedup key")),
                    (key, parameters) -> flows.runner().signal(run(key), parameters.getOrDefault("name", "").strip(),
                        parameters.getOrDefault("payload", ""), blankToNull(parameters.get("dedup")))),
                Action.withParameters("cancel", "Cancel", "Cancel this run: it stops at its next call and its compensations run.",
                    List.of(Parameter.required("reason", "Reason")),
                    (key, parameters) -> flows.runner().cancel(run(key), parameters.getOrDefault("reason", "cancelled by an operator"))),
                Action.withParameters("terminate", "Terminate", "End this run now, without running its compensations.",
                    List.of(Parameter.required("reason", "Reason")), (key, parameters) -> {
                        if (flows.terminate(id(key), parameters.getOrDefault("reason", "")).isEmpty()) {
                            throw new IllegalStateException("Run " + key + " has finished");
                        }
                    }),
                Action.of("retry", "Retry", "Run this run again: a stuck one from its journal, a failed one from the step that failed.",
                    key -> flows.retry(id(key))),
                Action.of("skip-compensation", "Skip compensation",
                    "Go on as if the failed compensation succeeded: only once you have undone by hand what it was to undo.",
                    key -> flows.skipCompensation(id(key))));
        }

        private RunView run(String key) {
            return flows.run(id(key)).orElseThrow(() -> new IllegalArgumentException("No run " + key));
        }

        private static long id(String key) {
            try {
                return Long.parseLong(key);
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("Not a run id: " + key, e);
            }
        }

        private static @Nullable String blankToNull(@Nullable String text) {
            return text == null || text.isBlank() ? null : text.strip();
        }
    }

    /** The {@code flow-journal} view: the journal of the run an operator chose in {@code flow-runs}, as a timeline. */
    static final class Journal implements OperatorView {

        private static final int SHOWN = 300;

        private final Flows flows;
        private volatile @Nullable Long runId;

        Journal(Flows flows) {
            this.flows = flows;
        }

        void show(long runId) {
            this.runId = runId;
        }

        @Override
        public String name() {
            return "flow-journal";
        }

        @Override
        public String title() {
            return "Workflow journal";
        }

        @Override
        public String note() {
            Long shown = runId;
            if (shown == null) {
                return "Choose Journal on a run in Workflow runs to see what its code did, in order.";
            }
            return flows.run(shown).map(run -> "Run " + run.runId() + ", " + run.workflow() + "/" + run.runKey() + ", " + run.status().stored()
                + ", activation " + run.activation() + ", generation " + run.generation() + ": what its code did, in the order of its calls.")
                .orElse("Run " + shown + " is gone: deleted after its retention.");
        }

        @Override
        public List<Column> columns() {
            return List.of(Column.of("seq", "Seq", Column.Kind.CODE), Column.text("kind", "Kind"), Column.of("name", "Name", Column.Kind.CODE),
                Column.of("result", "Result", Column.Kind.CODE), Column.text("attempts", "Attempts"),
                Column.of("started", "Started", Column.Kind.TIME), Column.of("finished", "Journaled", Column.Kind.TIME),
                Column.of("error", "Error", Column.Kind.CODE));
        }

        @Override
        public List<Row> rows() {
            Long shown = runId;
            if (shown == null) {
                return List.of();
            }
            return flows.journal(shown).stream().map(event -> {
                Map<String, Object> values = new LinkedHashMap<>();
                values.put("seq", event.seq());
                values.put("kind", event.kind());
                if (event.name() != null) {
                    values.put("name", event.name());
                }
                if (event.result() != null) {
                    values.put("result", cut(event.result()));
                }
                values.put("attempts", event.attempts());
                if (event.startedAt() != null) {
                    values.put("started", event.startedAt());
                }
                values.put("finished", event.finishedAt());
                if (event.failed()) {
                    values.put("error", cut(event.errorType() + (event.error() == null ? "" : ": " + event.error())));
                }
                return Row.of(event.seq(), values);
            }).toList();
        }

        private static String cut(String text) {
            return text.length() > SHOWN ? text.substring(0, SHOWN) + "…" : text;
        }
    }
}
