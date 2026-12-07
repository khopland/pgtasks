package io.github.khopland.pgtasks.flow;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.LongStream;

import io.github.khopland.pgtasks.admin.FinishedQuery;
import io.github.khopland.pgtasks.admin.TaskQuery;
import io.github.khopland.pgtasks.admin.TaskView;
import io.github.khopland.pgtasks.engine.extension.OperatorView;

import org.jspecify.annotations.Nullable;

/**
 * The {@code flows} view: each workflow's runs by status, what finished in the last day, and the
 * topics of workflows with runs that need an operator marked so on the dashboard.
 */
final class FlowsView implements OperatorView {

    /** The statuses an operator has to act on. */
    private static final Set<RunStatus> NEED_OPERATOR = Set.of(RunStatus.STUCK, RunStatus.COMPENSATION_FAILED);
    /** The final statuses, counted over the last day. */
    private static final List<RunStatus> FINISHED = List.of(RunStatus.COMPLETED, RunStatus.FAILED, RunStatus.CANCELLED, RunStatus.TERMINATED);
    /** The prefix of the keys of the last day's counts, such as {@code day-completed}. */
    private static final String DAY = "day-";
    private static final String HOURLY = "hourly";
    private static final String HOURLY_FAILED = "hourly-failed";
    /** Hours in the series: this one and the 23 before. */
    private static final int HOURS = 24;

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
        return "Runs by status but completed, and the runs that finished in the last 24 hours, by how they finished and by hour. "
            + "Finished runs are kept for flow.retention (30 days unless set per workflow topic). "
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
        for (RunStatus status : FINISHED) {
            columns.add(Column.text(DAY + status.stored(), label(status) + ", 24 h"));
        }
        columns.add(Column.of(HOURLY, "Completed per hour", Column.Kind.SERIES));
        columns.add(Column.of(HOURLY_FAILED, "Failed per hour", Column.Kind.SERIES));
        return columns;
    }

    private static String label(RunStatus status) {
        String words = status.stored().replace('_', ' ');
        return Character.toUpperCase(words.charAt(0)) + words.substring(1);
    }

    @Override
    public List<Row> rows() {
        Map<String, Map<RunStatus, Long>> counts = byWorkflow();
        long hour = Math.floorDiv(flows.runner().context().clock().instant().getEpochSecond(), 3600);
        long first = hour - HOURS + 1;
        Map<String, Map<RunStatus, long[]>> hourly = new LinkedHashMap<>();
        for (Flows.FinishedCount count : flows.finished(Instant.ofEpochSecond(first * 3600))) {
            int slot = (int) (count.hour().getEpochSecond() / 3600 - first);
            if (slot >= 0 && slot < HOURS) {
                hourly.computeIfAbsent(count.workflow(), workflow -> new EnumMap<>(RunStatus.class))
                    .computeIfAbsent(count.status(), status -> new long[HOURS])[slot] += count.runs();
            }
        }
        return flows.workflows().stream().map(registration -> {
            String workflow = registration.ref().name();
            Map<String, Object> values = new LinkedHashMap<>();
            values.put("workflow", workflow);
            values.put("topic", registration.ref().topicName());
            values.put("version", registration.options().version());
            counts.getOrDefault(workflow, Map.of()).forEach((status, runs) -> values.put(status.stored(), runs));
            Map<RunStatus, long[]> finished = hourly.getOrDefault(workflow, Map.of());
            for (RunStatus status : FINISHED) {
                values.put(DAY + status.stored(), LongStream.of(finished.getOrDefault(status, new long[HOURS])).sum());
            }
            values.put(HOURLY, series(finished.get(RunStatus.COMPLETED)));
            values.put(HOURLY_FAILED, series(finished.get(RunStatus.FAILED)));
            return Row.of(workflow, values);
        }).toList();
    }

    private static List<Long> series(long @Nullable [] counts) {
        return counts == null ? Collections.nCopies(HOURS, 0L) : LongStream.of(counts).boxed().toList();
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

    /**
     * The {@code flow-runs} view: runs that need an operator, then unfinished runs, with what
     * operators can do to them. Each opens on its own page with its journal and driver tasks.
     */
    static final class Runs implements OperatorView {

        /** The statuses listed, in this order, and how many runs of each at most. */
        private static final List<RunStatus> LISTED = List.of(RunStatus.STUCK, RunStatus.COMPENSATION_FAILED, RunStatus.FAILED,
            RunStatus.COMPENSATING, RunStatus.RUNNING, RunStatus.WAITING, RunStatus.PENDING);
        private static final int PER_STATUS = 25;
        private static final int ERROR_SHOWN = 300;
        /** How much of a value a run's page shows: its input and output, and each event's result. */
        private static final int VALUE_SHOWN = 4000;
        private static final int TASKS_SHOWN = 25;
        /** Journal kinds whose result is when they end: a sleep's wake, an await's timeout, a step's next attempt. */
        private static final Set<String> TIMED = Set.of("sleep", "await", "step_retry");
        /** Journal kinds whose result the run recorded rather than computed from task data: a time, an id, a seed, a version. */
        private static final Set<String> RECORDED = Set.of("now", "uuid", "random", "version");

        private final Flows flows;

        Runs(Flows flows) {
            this.flows = flows;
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
                + "A run opens with its journal: what its code did, call by call.";
        }

        @Override
        public List<Column> columns() {
            return List.of(Column.of("run", "Run", Column.Kind.CODE), Column.of("workflow", "Workflow", Column.Kind.CODE),
                Column.of("key", "Key", Column.Kind.CODE), Column.of("status", "Status", Column.Kind.STATUS),
                Column.text("waiting", "Waiting for"), Column.of("wake", "Wakes", Column.Kind.TIME), Column.text("journal", "Events"),
                Column.of("updated", "Updated", Column.Kind.TIME), Column.of("error", "Error", Column.Kind.CODE).payload());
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
                        values.put("error", cut(error, ERROR_SHOWN));
                    }
                    rows.add(new Row(Long.toString(run.runId()), values, actions(run)));
                }
            }
            return rows;
        }

        @Override
        public boolean hasDetail() {
            return true;
        }

        /** A run by its id, or by {@code <workflow>/<key>}: with its journal and the tasks that drove it. */
        @Override
        public Optional<Detail> detail(String key) {
            return find(key).map(run -> {
                Map<String, Object> values = new LinkedHashMap<>();
                values.put("run", run.runId());
                values.put("workflow", run.workflow());
                values.put("topic", "flow." + run.workflow());
                values.put("key", run.runKey());
                values.put("version", run.version());
                values.put("status", run.status().stored());
                putIfPresent(values, "waiting", run.waitingFor());
                putIfPresent(values, "wake", run.wakeAt());
                putIfPresent(values, "deadline", run.deadline());
                putIfPresent(values, "cancel", run.cancelRequested());
                putIfPresent(values, "parent", run.parentRunId());
                values.put("activation", run.activation());
                values.put("generation", run.generation());
                values.put("events", run.journalLength());
                values.put("created", run.createdAt());
                values.put("updated", run.updatedAt());
                putIfPresent(values, "finished", run.finishedAt());
                putIfPresent(values, "input", run.input() == null ? null : cut(run.input(), VALUE_SHOWN));
                putIfPresent(values, "output", run.output() == null ? null : cut(run.output(), VALUE_SHOWN));
                putIfPresent(values, "error", run.error());
                List<Column> fields = List.of(Column.of("run", "Run", Column.Kind.CODE), Column.of("workflow", "Workflow", Column.Kind.CODE),
                    Column.of("topic", "Topic", Column.Kind.TOPIC), Column.of("key", "Key", Column.Kind.CODE), Column.text("version", "Version"),
                    Column.of("status", "Status", Column.Kind.STATUS), Column.text("waiting", "Waiting for"),
                    Column.of("wake", "Wakes", Column.Kind.TIME), Column.of("deadline", "Deadline", Column.Kind.TIME),
                    Column.text("cancel", "Asked to stop"), Column.of("parent", "Parent run", Column.Kind.CODE),
                    Column.text("activation", "Activations"), Column.text("generation", "Continued as new"), Column.text("events", "Events"),
                    Column.of("created", "Started", Column.Kind.TIME), Column.of("updated", "Updated", Column.Kind.TIME),
                    Column.of("finished", "Finished", Column.Kind.TIME), Column.of("input", "Input", Column.Kind.CODE).payload(),
                    Column.of("output", "Output", Column.Kind.CODE).payload(), Column.of("error", "Error", Column.Kind.CODE).payload());
                return Detail.of("Run " + run.runId(), fields, values, actions(run)).withTable(journal(run)).withTable(tasks(run));
            });
        }

        private Table journal(RunView run) {
            List<Row> rows = flows.journal(run.runId()).stream().map(event -> {
                Map<String, Object> values = new LinkedHashMap<>();
                values.put("seq", event.seq());
                values.put("kind", event.kind());
                putIfPresent(values, "name", event.name());
                String result = event.result() == null ? null : cut(event.result(), VALUE_SHOWN);
                putIfPresent(values, TIMED.contains(event.kind()) ? "until" : RECORDED.contains(event.kind()) ? "recorded" : "result", result);
                putIfPresent(values, "type", event.resultType());
                values.put("attempts", event.attempts());
                putIfPresent(values, "started", event.startedAt());
                values.put("finished", event.finishedAt());
                putIfPresent(values, "failure", event.errorType());
                putIfPresent(values, "error", event.error());
                return Row.of(event.seq(), values);
            }).toList();
            return Table.of("journal", "Journal", List.of(Column.of("seq", "Seq", Column.Kind.CODE), Column.text("kind", "Kind"),
                Column.of("name", "Name", Column.Kind.CODE), Column.of("result", "Result", Column.Kind.CODE).payload(),
                Column.of("until", "Until", Column.Kind.TIME), Column.of("recorded", "Recorded", Column.Kind.CODE), Column.text("attempts", "Attempts"), Column.of("started", "Started", Column.Kind.TIME),
                Column.of("finished", "Journaled", Column.Kind.TIME), Column.of("failure", "Failed with", Column.Kind.CODE),
                Column.of("error", "Error", Column.Kind.CODE).payload()), rows)
                .withNote("What its code did, in the order of its calls: each step's result, or what it threw after its last attempt.");
        }

        /** The run's driver tasks: the tasks of its workflow's topic with its key, unfinished first, newest first. */
        private Table tasks(RunView run) {
            String topic = "flow." + run.workflow();
            List<TaskView> tasks = new ArrayList<>(flows.runner().context().admin().tasks(topic, TaskQuery.ALL.withIdentifier(run.runKey()), TASKS_SHOWN));
            tasks.addAll(flows.runner().context().admin().finished(topic, FinishedQuery.ALL.withIdentifier(run.runKey()), TASKS_SHOWN));
            List<Row> rows = tasks.stream().sorted(Comparator.comparing(TaskView::finished).thenComparing(TaskView::id, Comparator.reverseOrder()))
                .limit(TASKS_SHOWN).map(task -> {
                    Map<String, Object> values = new LinkedHashMap<>();
                    values.put("task", task.id());
                    values.put("state", task.state());
                    values.put("attempts", task.attempt());
                    values.put("created", task.createdAt());
                    putIfPresent(values, "completed", task.completedAt());
                    return Row.of(Long.toString(task.id()), values);
                }).toList();
            return Table.of("tasks", "Driver tasks", List.of(Column.of("task", "Task", Column.Kind.TASK),
                Column.of("state", "State", Column.Kind.STATUS), Column.of("completed", "Finished", Column.Kind.TIME),
                Column.of("created", "Pushed", Column.Kind.TIME), Column.text("attempts", "Attempts")), rows)
                .withNote("Each activation of the run is a task of " + topic + " with the run's key, until it finishes.");
        }

        private static Set<String> actions(RunView run) {
            Set<String> actions = new LinkedHashSet<>();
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
                Action.withParameters("signal", "Signal", null, List.of(Parameter.required("name", "Signal"),
                    Parameter.required("payload", "Payload").withPlaceholder("{\"approved\": true}"), Parameter.optional("dedup", "Dedup key")),
                    (key, parameters) -> flows.runner().signal(run(key), parameters.getOrDefault("name", "").strip(),
                        parameters.getOrDefault("payload", ""), blankToNull(parameters.get("dedup")))),
                Action.withParameters("cancel", "Cancel", "Cancel this run: it stops at its next call and its compensations run.",
                    List.of(Parameter.required("reason", "Reason")),
                    (key, parameters) -> flows.runner().cancel(run(key), parameters.getOrDefault("reason", "cancelled by an operator"))),
                Action.withParameters("terminate", "Terminate", "End this run now, without running its compensations.",
                    List.of(Parameter.required("reason", "Reason")), (key, parameters) -> {
                        if (flows.terminate(run(key).runId(), parameters.getOrDefault("reason", "")).isEmpty()) {
                            throw new IllegalStateException("Run " + key + " has finished");
                        }
                    }),
                Action.of("retry", "Retry", "Run this run again: a stuck one from its journal, a failed one from the step that failed.",
                    key -> flows.retry(run(key).runId())),
                Action.of("skip-compensation", "Skip compensation",
                    "Go on as if the failed compensation succeeded: only once you have undone by hand what it was to undo.",
                    key -> flows.skipCompensation(run(key).runId())));
        }

        private RunView run(String key) {
            return find(key).orElseThrow(() -> new IllegalArgumentException("No run " + key));
        }

        /** A run by its id, or by {@code <workflow>/<key>}. */
        private Optional<RunView> find(String key) {
            int slash = key.indexOf('/');
            if (slash > 0) {
                return flows.run(key.substring(0, slash), key.substring(slash + 1));
            }
            try {
                return flows.run(Long.parseLong(key));
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("Not a run id or <workflow>/<key>: " + key, e);
            }
        }

        private static String cut(String text, int shown) {
            return text.length() > shown ? text.substring(0, shown) + "…" : text;
        }

        private static void putIfPresent(Map<String, Object> values, String key, @Nullable Object value) {
            if (value != null) {
                values.put(key, value);
            }
        }

        private static @Nullable String blankToNull(@Nullable String text) {
            return text == null || text.isBlank() ? null : text.strip();
        }
    }
}
