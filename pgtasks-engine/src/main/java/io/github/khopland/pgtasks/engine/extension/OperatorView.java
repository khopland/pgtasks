package io.github.khopland.pgtasks.engine.extension;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;

import org.jspecify.annotations.Nullable;

/**
 * What an extension shows operators and lets them do, in two parts, each optional: a table of
 * rows with actions on a row, such as recurring tasks with "Run now", and what it says about each
 * topic, a short status and actions on the topic, such as "breaker open" with "Close". The starter's
 * endpoint serves it: the overview ({@code GET /actuator/tasks}) lists the views and what each
 * says about each topic, and {@code GET /actuator/tasks/extensions/{name}} a view's rows. Its
 * dashboard draws the table as a panel on the overview, the status next to each topic, and the
 * topic's actions on its page. Register one with {@link ExtensionContext#operatorView};
 * {@code TaskEngine.operatorViews()} lists them.
 *
 * <pre>{@code
 * context.operatorView(new OperatorView() {
 *     public String name() { return "breaker"; }
 *     public String title() { return "Open circuit breakers"; }
 *     public List<Column> columns() {
 *         return List.of(Column.of("topic", "Topic", Column.Kind.TOPIC), Column.of("since", "Open since", Column.Kind.TIME));
 *     }
 *     public List<Row> rows() {
 *         return open().stream().map(b -> Row.of(b.topic(), Map.of("topic", b.topic(), "since", b.openedAt()), "close")).toList();
 *     }
 *     public TopicState topic(String topic) {
 *         return isOpen(topic) ? TopicState.of("breaker open", "close") : null;
 *     }
 *     public List<Action> actions() {
 *         return List.of(Action.of("close", "Close", "Claims start again before the next probe.", this::close));
 *     }
 * });
 * }</pre>
 *
 * A row can also open on a page of its own, with more than its table shows: a view that says it
 * {@linkplain #hasDetail has detail} answers {@link #detail} with the row's fields, tables under it
 * (such as a workflow run's journal) and its actions, at
 * {@code GET /actuator/tasks/extensions/{name}/row?key=<row key>}.
 *
 * <p>Every method is called on each request, on the request's thread: keep them quick. The endpoint
 * asks {@link #topics} once per request for all the topics it shows, {@link #rows} only when
 * a view's rows are asked for, and {@link #detail} only for the row asked for. One that throws fails only this view's part of the request: the
 * endpoint shows the error in its place, and the rest of the page as usual.
 */
public interface OperatorView {

    /** Lowercase words with hyphens, such as {@code pause} or {@code run-now}. */
    Pattern NAME = Pattern.compile("[a-z][a-z0-9]*(-[a-z0-9]+)*");

    /** Its path in the endpoint, {@code extensions/<name>}: a lowercase word, unique per engine, such as {@code schedules}. */
    String name();

    /** The panel's heading, such as "Recurring tasks". */
    String title();

    /** A sentence under the panel saying what the rows mean, if any. */
    default @Nullable String note() {
        return null;
    }

    /** The table's columns, in order: which value of each row they show, and how. None, the default, for a view without a table. */
    default List<Column> columns() {
        return List.of();
    }

    /** The table's rows, as they are now; none by default. */
    default List<Row> rows() {
        return List.of();
    }

    /**
     * Whether its rows open on a page of their own, answered by {@link #detail}: the dashboard
     * makes each row a link to it. False by default.
     */
    default boolean hasDetail() {
        return false;
    }

    /**
     * The row with this key in full, for a page of its own, or empty if there's no such row now,
     * the default. It may be a row the table doesn't list, such as a workflow run that completed.
     * Its actions are this view's, given the same key.
     */
    default Optional<Detail> detail(String key) {
        return Optional.empty();
    }

    /**
     * What operators can do: to a row, given the row's key, or to a topic, given its name. Each
     * row and {@linkplain #topic topic state} names the ones it offers now. None by default.
     */
    default List<Action> actions() {
        return List.of();
    }

    /**
     * What it says about a topic now, any topic in the store: a short status such as
     * {@code "paused"}, and the actions it offers on it, or null for nothing, the default.
     */
    default @Nullable TopicState topic(String topic) {
        return null;
    }

    /**
     * What it says about each of these topics now, by topic name, leaving out those it says
     * nothing about. The endpoint asks this once per request for every topic it shows, so a view
     * that reads its state from the store reads it here in one go. By default, {@link #topic} for each.
     */
    default Map<String, TopicState> topics(Set<String> topics) {
        Map<String, TopicState> states = new LinkedHashMap<>();
        for (String topic : topics) {
            TopicState state = topic(topic);
            if (state != null) {
                states.put(topic, state);
            }
        }
        return states;
    }

    /** What a view says about one topic. */
    final class TopicState {

        private final @Nullable String status;
        private final Set<String> actions;

        /**
         * Creates a topic state.
         *
         * @param status  shown next to the topic, such as "paused"; null for no status
         * @param actions the names of the {@linkplain #actions() actions} it offers on the topic now
         */
        public TopicState(@Nullable String status, Set<String> actions) {
            this.status = status;
            this.actions = Collections.unmodifiableSet(new LinkedHashSet<>(Objects.requireNonNull(actions, "actions")));
        }

        /** A status, or null for none, and the names of the actions offered on the topic now. */
        public static TopicState of(@Nullable String status, String... actions) {
            return new TopicState(status, Set.of(actions));
        }

        /** Shown next to the topic, such as "paused", or null for no status. */
        public @Nullable String status() {
            return status;
        }

        /** Names of the actions offered on the topic now. */
        public Set<String> actions() {
            return actions;
        }

        @Override
        public boolean equals(@Nullable Object other) {
            return other instanceof TopicState that
                && Objects.equals(status, that.status)
                && actions.equals(that.actions);
        }

        @Override
        public int hashCode() {
            return Objects.hash(status, actions);
        }

        @Override
        public String toString() {
            return "TopicState[status=" + status + ", actions=" + actions + "]";
        }
    }

    /** A column of the table. */
    final class Column {

        /** How the dashboard draws a value; the endpoint returns it as text, a number or a boolean either way. */
        public enum Kind {
            /** Plain text. */
            TEXT,
            /** Text in a fixed-width font, such as a cron expression or an id. */
            CODE,
            /** An instant, drawn as "3 min ago" or "in 2 h". */
            TIME,
            /** A topic name, drawn as a link to the topic. */
            TOPIC,
            /** A boolean, drawn as yes or no. */
            FLAG,
            /**
             * A short state in lowercase words, such as {@code failed} or {@code waiting}, drawn as a
             * badge colored by how bad it sounds.
             */
            STATUS,
            /** A task id, drawn as a link to the task. */
            TASK,
            /** Numbers over time, oldest first, such as runs finished per hour: drawn as a small bar chart. */
            SERIES
        }

        private final String key;
        private final String label;
        private final Kind kind;
        private final boolean payload;

        /**
         * Creates a column definition.
         *
         * @param key   the value it shows from each row
         * @param label its heading
         * @param kind  how the dashboard renders values in this column
         */
        public Column(String key, String label, Kind kind) {
            this(key, label, kind, false);
        }

        private Column(String key, String label, Kind kind, boolean payload) {
            this.key = Objects.requireNonNull(key, "key");
            this.label = Objects.requireNonNull(label, "label");
            this.kind = Objects.requireNonNull(kind, "kind");
            this.payload = payload;
            if (key.isBlank()) {
                throw new IllegalArgumentException("A column needs the key of the value it shows");
            }
        }

        /**
         * A copy whose values are task data, such as a payload, a workflow's input or a step's
         * result or error message: the endpoint hides them where it hides payloads
         * ({@code management.endpoint.tasks.show-values}).
         */
        public Column payload() {
            return new Column(key, label, kind, true);
        }

        /** Whether its values are task data, hidden where payloads are. */
        public boolean showsPayload() {
            return payload;
        }

        /** A column showing the rows' values under this key, drawn as the kind says. */
        public static Column of(String key, String label, Kind kind) {
            return new Column(key, label, kind);
        }

        /** A column of plain text. */
        public static Column text(String key, String label) {
            return new Column(key, label, Kind.TEXT);
        }

        /** The value key shown from each row. */
        public String key() {
            return key;
        }

        /** The column heading. */
        public String label() {
            return label;
        }

        /** How the dashboard renders values in this column. */
        public Kind kind() {
            return kind;
        }

        @Override
        public boolean equals(@Nullable Object other) {
            return other instanceof Column that
                && key.equals(that.key)
                && label.equals(that.label)
                && kind == that.kind
                && payload == that.payload;
        }

        @Override
        public int hashCode() {
            return Objects.hash(key, label, kind, payload);
        }

        @Override
        public String toString() {
            return "Column[key=" + key + ", label=" + label + ", kind=" + kind + (payload ? ", payload" : "") + "]";
        }
    }

    /** One row of the table. */
    final class Row {

        private final String key;
        private final Map<String, Object> values;
        private final Set<String> actions;

        /**
         * Creates a row.
         *
         * @param key     what an action on the row is given, such as a topic's or a schedule's name;
         *                unique within the view
         * @param values  by column key: text, a number, a boolean, an {@link java.time.Instant} or
         *                {@link java.time.Duration}, or a list of these, such as the topics of a
         *                {@link Column.Kind#TOPIC} column; anything else is shown as text, and a
         *                column the row has no value for shows nothing
         * @param actions the names of the {@linkplain #actions() actions} this row offers now
         */
        public Row(String key, Map<String, Object> values, Set<String> actions) {
            this.key = Objects.requireNonNull(key, "key");
            this.values = Collections.unmodifiableMap(new LinkedHashMap<>(Objects.requireNonNull(values, "values")));
            this.actions = Collections.unmodifiableSet(new LinkedHashSet<>(Objects.requireNonNull(actions, "actions")));
        }

        /** A row with these values by column key, and the names of the actions it offers now. */
        public static Row of(String key, Map<String, ?> values, String... actions) {
            return new Row(key, Collections.unmodifiableMap(values), Set.of(actions));
        }

        /** Unique row key within the view. */
        public String key() {
            return key;
        }

        /** Values by column key. */
        public Map<String, Object> values() {
            return values;
        }

        /** Names of the actions offered on this row now. */
        public Set<String> actions() {
            return actions;
        }

        @Override
        public boolean equals(@Nullable Object other) {
            return other instanceof Row that
                && key.equals(that.key)
                && values.equals(that.values)
                && actions.equals(that.actions);
        }

        @Override
        public int hashCode() {
            return Objects.hash(key, values, actions);
        }

        @Override
        public String toString() {
            return "Row[key=" + key + ", values=" + values + ", actions=" + actions + "]";
        }
    }

    /**
     * A row opened on a page of its own ({@link #detail}): a title, its fields with their values,
     * the actions it offers now, and tables under it.
     */
    final class Detail {

        private final String title;
        private final List<Column> fields;
        private final Map<String, Object> values;
        private final Set<String> actions;
        private final List<Table> tables;

        private Detail(String title, List<Column> fields, Map<String, Object> values, Set<String> actions, List<Table> tables) {
            this.title = Objects.requireNonNull(title, "title");
            this.fields = List.copyOf(Objects.requireNonNull(fields, "fields"));
            this.values = Collections.unmodifiableMap(new LinkedHashMap<>(Objects.requireNonNull(values, "values")));
            this.actions = Collections.unmodifiableSet(new LinkedHashSet<>(Objects.requireNonNull(actions, "actions")));
            this.tables = List.copyOf(Objects.requireNonNull(tables, "tables"));
        }

        /**
         * A row in full, without tables yet.
         *
         * @param title   the page's heading, such as "Run 4711"
         * @param fields  which values to show, in order, with their labels and how to draw them
         * @param values  by field key, as a {@link Row}'s values; a field without a value shows nothing
         * @param actions the names of the view's {@linkplain OperatorView#actions() actions} it offers now
         */
        public static Detail of(String title, List<Column> fields, Map<String, ?> values, Set<String> actions) {
            return new Detail(title, fields, Collections.unmodifiableMap(values), actions, List.of());
        }

        /** A copy with this table under the fields, after the ones it has. */
        public Detail withTable(Table table) {
            List<Table> more = new ArrayList<>(tables);
            more.add(Objects.requireNonNull(table, "table"));
            return new Detail(title, fields, values, actions, more);
        }

        /** The page's heading. */
        public String title() {
            return title;
        }

        /** The fields shown, in order. */
        public List<Column> fields() {
            return fields;
        }

        /** Values by field key. */
        public Map<String, Object> values() {
            return values;
        }

        /** Names of the actions offered on it now. */
        public Set<String> actions() {
            return actions;
        }

        /** The tables under its fields, in order. */
        public List<Table> tables() {
            return tables;
        }

        @Override
        public boolean equals(@Nullable Object other) {
            return other instanceof Detail that
                && title.equals(that.title)
                && fields.equals(that.fields)
                && values.equals(that.values)
                && actions.equals(that.actions)
                && tables.equals(that.tables);
        }

        @Override
        public int hashCode() {
            return Objects.hash(title, fields, values, actions, tables);
        }

        @Override
        public String toString() {
            return "Detail[title=" + title + ", values=" + values + ", actions=" + actions + ", tables=" + tables + "]";
        }
    }

    /** A table on a {@link Detail} page, such as a workflow run's journal. Its rows offer no actions. */
    final class Table {

        private final String name;
        private final String title;
        private final @Nullable String note;
        private final List<Column> columns;
        private final List<Row> rows;

        private Table(String name, String title, @Nullable String note, List<Column> columns, List<Row> rows) {
            this.name = Objects.requireNonNull(name, "name");
            this.title = Objects.requireNonNull(title, "title");
            this.note = note;
            this.columns = List.copyOf(Objects.requireNonNull(columns, "columns"));
            this.rows = List.copyOf(Objects.requireNonNull(rows, "rows"));
            if (!NAME.matcher(name).matches()) {
                throw new IllegalArgumentException("Invalid table name '" + name + "': lowercase words with hyphens, such as journal");
            }
        }

        /**
         * A table.
         *
         * @param name    lowercase words with hyphens, unique on its page, such as {@code journal}:
         *                what a dashboard may know it by to draw it its own way
         * @param title   its heading
         * @param columns its columns
         * @param rows    its rows, in order
         */
        public static Table of(String name, String title, List<Column> columns, List<Row> rows) {
            return new Table(name, title, null, columns, rows);
        }

        /** A copy with a sentence under it saying what its rows mean. */
        public Table withNote(@Nullable String note) {
            return new Table(name, title, note, columns, rows);
        }

        /** What it is known by on its page. */
        public String name() {
            return name;
        }

        /** Its heading. */
        public String title() {
            return title;
        }

        /** A sentence under it, or null. */
        public @Nullable String note() {
            return note;
        }

        /** Its columns, in order. */
        public List<Column> columns() {
            return columns;
        }

        /** Its rows, in order. */
        public List<Row> rows() {
            return rows;
        }

        @Override
        public boolean equals(@Nullable Object other) {
            return other instanceof Table that
                && name.equals(that.name)
                && title.equals(that.title)
                && Objects.equals(note, that.note)
                && columns.equals(that.columns)
                && rows.equals(that.rows);
        }

        @Override
        public int hashCode() {
            return Objects.hash(name, title, note, columns, rows);
        }

        @Override
        public String toString() {
            return "Table[name=" + name + ", rows=" + rows.size() + "]";
        }
    }

    /**
     * An input parameter for a parameterized {@link Action}, rendered as a form field in the
     * dashboard and passed in the {@code params} map of {@code POST /extensions/<view>/<action>}.
     */
    final class Parameter {

        private final String name;
        private final String label;
        private final boolean required;
        private final @Nullable String placeholder;
        private final List<String> options;
        private final @Nullable String defaultValue;

        private Parameter(String name, String label, boolean required, @Nullable String placeholder,
                          List<String> options, @Nullable String defaultValue) {
            this.name = Objects.requireNonNull(name, "name");
            this.label = Objects.requireNonNull(label, "label");
            if (name.isBlank()) {
                throw new IllegalArgumentException("A parameter needs a non-blank name");
            }
            if (label.isBlank()) {
                throw new IllegalArgumentException("A parameter needs a non-blank label");
            }
            this.required = required;
            this.placeholder = placeholder;
            this.options = List.copyOf(Objects.requireNonNull(options, "options"));
            this.defaultValue = defaultValue;
        }

        /** A required text parameter. */
        public static Parameter required(String name, String label) {
            return new Parameter(name, label, true, null, List.of(), null);
        }

        /** An optional text parameter. */
        public static Parameter optional(String name, String label) {
            return new Parameter(name, label, false, null, List.of(), null);
        }

        /** The parameter key sent in {@code params}. */
        public String name() {
            return name;
        }

        /** The label shown next to the input in the dashboard. */
        public String label() {
            return label;
        }

        /** Whether a non-blank value must be supplied. */
        public boolean required() {
            return required;
        }

        /** Example input hint for text fields, or null. */
        public @Nullable String placeholder() {
            return placeholder;
        }

        /** Allowed values when shown as a dropdown, or empty for free text. */
        public List<String> options() {
            return options;
        }

        /** Pre-filled value in the dashboard, or null. */
        public @Nullable String defaultValue() {
            return defaultValue;
        }

        /** Returns a copy with an input placeholder. */
        public Parameter withPlaceholder(@Nullable String placeholder) {
            return new Parameter(name, label, required, placeholder, options, defaultValue);
        }

        /** Returns a copy restricted to a fixed list of choices (shown as a dropdown). */
        public Parameter withOptions(List<String> options) {
            return new Parameter(name, label, required, placeholder, options, defaultValue);
        }

        /** Returns a copy with a pre-filled default value. */
        public Parameter withDefault(@Nullable String defaultValue) {
            return new Parameter(name, label, required, placeholder, options, defaultValue);
        }

        @Override
        public boolean equals(@Nullable Object other) {
            return other instanceof Parameter that
                && name.equals(that.name)
                && label.equals(that.label)
                && required == that.required
                && Objects.equals(placeholder, that.placeholder)
                && options.equals(that.options)
                && Objects.equals(defaultValue, that.defaultValue);
        }

        @Override
        public int hashCode() {
            return Objects.hash(name, label, required, placeholder, options, defaultValue);
        }

        @Override
        public String toString() {
            return "Parameter[name=" + name + ", label=" + label + ", required=" + required + "]";
        }
    }

    /**
     * Something operators can do to a row or a topic, such as "Run now", "Pause", or a
     * parameterized action such as "Set override".
     */
    final class Action {

        private final String name;
        private final String label;
        private final @Nullable String confirm;
        private final List<Parameter> parameters;
        private final Perform perform;
        private final PerformWithParameters performWithParameters;

        private Action(String name, String label, @Nullable String confirm, List<Parameter> parameters,
                       Perform perform, PerformWithParameters performWithParameters) {
            this.name = Objects.requireNonNull(name, "name");
            this.label = Objects.requireNonNull(label, "label");
            this.confirm = confirm;
            this.parameters = List.copyOf(Objects.requireNonNull(parameters, "parameters"));
            this.perform = Objects.requireNonNull(perform, "perform");
            this.performWithParameters = Objects.requireNonNull(performWithParameters, "performWithParameters");
            if (!NAME.matcher(name).matches()) {
                throw new IllegalArgumentException("Invalid action name '" + name + "': lowercase words with hyphens, such as run-now");
            }
            Set<String> seen = new LinkedHashSet<>();
            for (Parameter param : this.parameters) {
                if (!seen.add(param.name())) {
                    throw new IllegalArgumentException("Duplicate parameter name '" + param.name() + "' on action '" + name + "'");
                }
            }
        }

        /** An action; {@code confirm} null for one the dashboard runs without asking. */
        public static Action of(String name, String label, @Nullable String confirm, Perform perform) {
            Objects.requireNonNull(perform, "perform");
            return new Action(name, label, confirm, List.of(), perform, (key, ignored) -> perform.perform(key));
        }

        /** A parameterized action: the dashboard shows a form for {@code parameters} before calling {@code perform}. */
        public static Action withParameters(String name, String label, @Nullable String confirm,
                                            List<Parameter> parameters, PerformWithParameters perform) {
            Objects.requireNonNull(perform, "perform");
            return new Action(name, label, confirm, parameters, key -> perform.perform(key, Map.of()), perform);
        }

        /** Its path in the endpoint, {@code extensions/<view>/<name>}: lowercase words with hyphens. */
        public String name() {
            return name;
        }

        /** The button's text. */
        public String label() {
            return label;
        }

        /** What the dashboard asks the operator to confirm before it acts, if it should ask. */
        public @Nullable String confirm() {
            return confirm;
        }

        /** The input parameters accepted by this action, in display order; empty for parameterless actions. */
        public List<Parameter> parameters() {
            return parameters;
        }

        /** Performs this action with no parameters (for parameterless actions). */
        public Perform perform() {
            return perform;
        }

        /** Performs this action with the given target key/topic and parameters map. */
        public void execute(String key, Map<String, String> params) throws Exception {
            performWithParameters.perform(key, params);
        }

        @Override
        public String toString() {
            return "Action[name=" + name + ", label=" + label + ", parameters=" + parameters + "]";
        }
    }

    /**
     * Performs an action on the row with this key, or the topic of this name; it throws to fail
     * the request with its message. The endpoint calls it only for a row or topic that offers it.
     */
    @FunctionalInterface
    interface Perform {
        /** Acts on the row with this key, or the topic of this name. */
        void perform(String key) throws Exception;
    }

    /**
     * Performs a parameterized action on a row or topic; throws to fail the request with its
     * message.
     */
    @FunctionalInterface
    interface PerformWithParameters {
        /** Acts on the row with this key, or the topic of this name, with validated operator parameters. */
        void perform(String key, Map<String, String> parameters) throws Exception;
    }
}
