package io.github.khopland.pgtasks.spring;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import io.github.khopland.pgtasks.SchemaMode;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * The {@code pgtasks.*} settings. Topics and their defaults are code, in
 * {@link io.github.khopland.pgtasks.engine.TaskConfigurer} and {@link io.github.khopland.pgtasks.engine.TaskGlobals}
 * beans; these properties hold only what differs per environment.
 *
 * <pre>
 * pgtasks:
 *   topics:
 *     assessment: { concurrency: 16, retry.give-up-after: 2d }
 * </pre>
 *
 * A topic that no configurer defines, or an unknown setting, fails startup.
 *
 * @param enabled         false for a node that only pushes tasks: it applies the schema and
 *                        registers its configured topics, so its pushes work whichever node starts
 *                        first, but it processes nothing, runs no housekeeping and listens for no
 *                        notifications. Other nodes, with it true, run the topics
 * @param store           where tasks live: {@code postgres} (the default, through the application's
 *                        DataSource) or {@code memory}, for local runs and tests. Memory is never
 *                        chosen on its own: without a DataSource, startup fails
 * @param schemaMode      how the Postgres store treats the pgtasks schema at startup: {@code migrate}
 *                        (the built-in runner), {@code validate} (Flyway, Liquibase or a DBA
 *                        pipeline applies it) or {@code none}, which leaves it to the application
 * @param schema          the Postgres schema the tasks live in, {@code pgtasks} by default: a plain
 *                        lowercase identifier. Applications sharing a database each need their own.
 *                        With Flyway or Liquibase, pass the same name to them (docs/operations.md)
 * @param node            this node's name in pgtasks.node, shown by the endpoint and the dashboard;
 *                        by default {@code <spring.application.name>@<host>}, where the host is
 *                        {@code HOSTNAME} (the pod's name in Kubernetes) or the machine's name
 * @param heartbeat       how often this node records that it is alive, 15 s by default; over what
 *                        a {@code TaskGlobals} bean sets
 * @param nodeExpiry      how long a node may stay silent before another node requeues its tasks,
 *                        10 minutes by default: what a node that dies without stopping
 *                        ({@code kill -9}) costs. Several heartbeats long, so a short pause or a
 *                        slow database isn't taken for a dead node
 * @param notifications   wake workers through LISTEN/NOTIFY; off relies on polling alone
 * @param shutdownTimeout how long running batches may finish when the application stops; what is
 *                        left is handed back without counting the attempt. 20 s, so the stop,
 *                        cancellation included, fits in Kubernetes' default grace period of 30 s;
 *                        keep it about 10 s below the platform's
 * @param topics          per topic: concurrency, batch-size, ordering, poll-interval,
 *                        batch-deadline, retry.max-attempts (a number or forever),
 *                        retry.give-up-after (such as 7d, or never), retry.first-backoff,
 *                        retry.max-backoff, retain.&lt;outcome&gt;
 * @param testing         adds a {@code TaskTester} bean, which records every push, for tests
 * @param version         the application's version, recorded with this node in pgtasks.node;
 *                        by default the build's, from {@code BuildProperties}
 *                        (the build-info goal of the Spring Boot Maven or Gradle plugin)
 * @param mdcHeaders      MDC keys that follow the work, such as a correlation id: each one the MDC
 *                        has when a task is pushed is stored as a header of the same name, and is
 *                        in the MDC again while a handler works on the task, so downstream pushes
 *                        carry it too ({@code TaskObserver.mdc})
 * @param extensions      the extensions' engine-wide settings by name, such as
 *                        {@code recurring.interval: 5s}; an extension's per-topic settings go under
 *                        {@code topics}, like the engine's own. One no installed extension declares
 *                        fails startup
 */
@ConfigurationProperties("pgtasks")
@SuppressWarnings("InvalidParam") // {@code none} is a schema mode, not a misspelt {@code node}
public record TaskProperties(
    @DefaultValue("true") boolean enabled,
    @DefaultValue("postgres") Store store,
    @DefaultValue("migrate") SchemaMode schemaMode,
    @DefaultValue("pgtasks") String schema,
    String node,
    Duration heartbeat,
    Duration nodeExpiry,
    @DefaultValue("true") boolean notifications,
    @DefaultValue("20s") Duration shutdownTimeout,
    Map<String, Map<String, String>> topics,
    @DefaultValue("false") boolean testing,
    String version,
    List<String> mdcHeaders,
    Map<String, String> extensions
) {

    /** Where tasks live; see {@code pgtasks.store}. */
    public enum Store {
        /** In the application's Postgres, through its DataSource. */
        POSTGRES,
        /** In memory, for local runs and tests. */
        MEMORY
    }

    public TaskProperties {
        topics = topics == null ? Map.of() : topics;
        mdcHeaders = mdcHeaders == null ? List.of() : List.copyOf(mdcHeaders);
        extensions = extensions == null ? Map.of() : Map.copyOf(extensions);
    }

    /** As the engine builder takes them: {@code topics.<topic>.<setting>} and {@code extensions.<setting>}. */
    public Map<String, String> overrides() {
        Map<String, String> overrides = new TreeMap<>();
        topics.forEach((topic, settings) -> settings.forEach((key, value) -> overrides.put("topics." + topic + "." + key, value)));
        extensions.forEach((key, value) -> overrides.put("extensions." + key, value));
        return overrides;
    }
}
