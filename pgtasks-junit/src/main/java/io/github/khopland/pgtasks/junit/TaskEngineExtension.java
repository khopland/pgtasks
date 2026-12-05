package io.github.khopland.pgtasks.junit;

import java.time.Duration;
import java.util.Objects;
import java.util.function.Consumer;

import javax.sql.DataSource;

import io.github.khopland.pgtasks.Tasks;
import io.github.khopland.pgtasks.engine.LocalTransactions;
import io.github.khopland.pgtasks.engine.TaskAdmin;
import io.github.khopland.pgtasks.engine.TaskConfigurer;
import io.github.khopland.pgtasks.engine.TaskEngine;
import io.github.khopland.pgtasks.engine.TaskEngineBuilder;
import io.github.khopland.pgtasks.engine.TaskTester;
import io.github.khopland.pgtasks.memory.InMemoryTaskStore;
import io.github.khopland.pgtasks.spi.ManualClock;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.ParameterContext;
import org.junit.jupiter.api.extension.ParameterResolver;

/**
 * A task engine for each test, on the in-memory store with a {@link ManualClock}, started before
 * the test and stopped after it: handlers tested without a database or Spring, retries and delays
 * jumped through with {@link TaskTester#advance} or {@link TaskTester#drain}.
 *
 * <pre>{@code
 * @RegisterExtension
 * static TaskEngineExtension tasks = TaskEngineExtension.of(new NotifyTasks(new FakeMailer()));
 *
 * @Test
 * void sends_a_notice(Tasks tasks, TaskTester tester) {
 *     tasks.independently().push(NOTIFY, "anna", new Notice("hello"));
 *     tester.drain(NOTIFY);
 *     tester.assertPushed(ARCHIVE, 1);
 * }
 * }</pre>
 *
 * Test methods can take {@link TaskEngine}, {@link Tasks}, {@link TaskTester}, {@link TaskAdmin},
 * {@link ManualClock} and {@link LocalTransactions}, whose {@code inTransaction} gives
 * {@code tasks.push(...)} a transaction to join.
 *
 * <p>A batch resource's JDBC effects need a database: {@link #withDataSource} runs them on
 * connections from a test database while the tasks stay in memory.
 */
public final class TaskEngineExtension implements BeforeEachCallback, AfterEachCallback, ParameterResolver {

    private final Consumer<TaskEngineBuilder> setup;
    private final @Nullable DataSource dataSource;
    private @Nullable ManualClock clock;
    private @Nullable LocalTransactions transactions;
    private @Nullable TaskEngine engine;
    private @Nullable TaskTester tester;

    private TaskEngineExtension(Consumer<TaskEngineBuilder> setup, @Nullable DataSource dataSource) {
        this.setup = Objects.requireNonNull(setup, "setup");
        this.dataSource = dataSource;
    }

    /** An engine with these configurers, and defaults for everything else. */
    public static TaskEngineExtension of(TaskConfigurer... configurers) {
        return with(builder -> {
            for (TaskConfigurer configurer : configurers) {
                builder.configure(configurer);
            }
        });
    }

    /** An engine set up on the builder, which already has the store and transactions. */
    public static TaskEngineExtension with(Consumer<TaskEngineBuilder> setup) {
        return new TaskEngineExtension(setup, null);
    }

    /**
     * The same engine, with batch resources' JDBC effects ({@code beforeCommit}) run on connections
     * from this data source, so they can be checked in the database. Tasks stay in memory.
     */
    public TaskEngineExtension withDataSource(DataSource dataSource) {
        return new TaskEngineExtension(setup, Objects.requireNonNull(dataSource, "dataSource"));
    }

    @Override
    public void beforeEach(ExtensionContext context) {
        ManualClock clock = ManualClock.startingNow();
        LocalTransactions transactions = new LocalTransactions();
        TaskEngineBuilder builder = TaskEngine.builder()
            .store(dataSource != null ? new InMemoryTaskStore(clock, dataSource) : new InMemoryTaskStore(clock)).transactions(transactions).node("test");
        setup.accept(builder);
        TaskEngine engine = builder.build().start();
        this.clock = clock;
        this.transactions = transactions;
        this.engine = engine;
        this.tester = TaskTester.of(engine);
    }

    @Override
    public void afterEach(ExtensionContext context) {
        TaskEngine running = engine;
        engine = null;
        clock = null;
        transactions = null;
        tester = null;
        if (running != null) {
            running.stop(Duration.ofSeconds(5));
        }
    }

    /** The current test's engine, started. */
    public TaskEngine engine() {
        return started(engine);
    }

    /** Pushes to the current test's engine. */
    public Tasks tasks() {
        return engine().tasks();
    }

    /** A tester for the current test's engine. */
    public TaskTester tester() {
        return started(tester);
    }

    /** The operator's side of the current test's engine. */
    public TaskAdmin admin() {
        return engine().admin();
    }

    /** The current test's clock, which only moves when told to. */
    public ManualClock clock() {
        return started(clock);
    }

    /** The transactions {@code tasks.push(...)} joins in the current test. */
    public LocalTransactions transactions() {
        return started(transactions);
    }

    private static <T> T started(@Nullable T value) {
        if (value == null) {
            throw new IllegalStateException("The engine runs only during a test: register the extension with @RegisterExtension");
        }
        return value;
    }

    @Override
    public boolean supportsParameter(ParameterContext parameter, ExtensionContext extension) {
        Class<?> type = parameter.getParameter().getType();
        return type == TaskEngine.class || type == Tasks.class || type == TaskTester.class || type == TaskAdmin.class
            || type == ManualClock.class || type == LocalTransactions.class;
    }

    @Override
    public Object resolveParameter(ParameterContext parameter, ExtensionContext extension) {
        Class<?> type = parameter.getParameter().getType();
        if (type == TaskEngine.class) {
            return engine();
        } else if (type == Tasks.class) {
            return tasks();
        } else if (type == TaskTester.class) {
            return tester();
        } else if (type == TaskAdmin.class) {
            return admin();
        } else if (type == ManualClock.class) {
            return clock();
        }
        return transactions();
    }
}
