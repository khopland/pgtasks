package io.github.khopland.pgtasks.test;

import java.util.Objects;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.ParameterContext;
import org.junit.jupiter.api.extension.ParameterResolver;

/**
 * Gives every test method its own fresh database on a real Postgres server.
 *
 * <pre>{@code
 * @RegisterExtension
 * static PostgresExtension postgres = PostgresExtension.migrated(database -> TaskSchema.migrate(database.dataSource()));
 *
 * @Test
 * void something(PostgresDatabase database) { ... }
 * }</pre>
 */
public final class PostgresExtension implements BeforeEachCallback, AfterEachCallback, ParameterResolver {

    private static final ExtensionContext.Namespace NAMESPACE = ExtensionContext.Namespace.create(PostgresExtension.class);

    /** Prepares a freshly created database, typically by running a changelog. */
    @FunctionalInterface
    public interface Preparation {
        /** Prepares the database before its test runs. */
        void prepare(PostgresDatabase database) throws Exception;
    }

    private final @Nullable String template;
    private final Preparation preparation;

    private PostgresExtension(@Nullable String template, Preparation preparation) {
        this.template = template;
        this.preparation = Objects.requireNonNull(preparation);
    }

    /** A fresh, empty database per test. */
    public static PostgresExtension empty() {
        return new PostgresExtension(null, database -> { });
    }

    /** A fresh database per test, prepared before the test runs, such as with the pgtasks schema. */
    public static PostgresExtension migrated(Preparation preparation) {
        return new PostgresExtension(null, preparation);
    }

    /**
     * A fresh database per test, copied from a template prepared once per JVM. Faster than running
     * the preparation before every test when the setup is identical across tests.
     *
     * @param template    names the template; the first test prepares it once per JVM
     * @param preparation fills the template before it is copied
     */
    public static PostgresExtension migrated(String template, Preparation preparation) {
        return new PostgresExtension(Objects.requireNonNull(template), preparation);
    }

    @Override
    public void beforeEach(ExtensionContext context) throws Exception {
        if (template != null) {
            PostgresDatabase database = TestPostgres.createDatabase(template, preparation);
            context.getStore(NAMESPACE).put(PostgresDatabase.class, database);
            return;
        }
        PostgresDatabase database = TestPostgres.createDatabase();
        context.getStore(NAMESPACE).put(PostgresDatabase.class, database);
        try {
            preparation.prepare(database);
        } catch (Exception | Error e) {
            database.close();
            context.getStore(NAMESPACE).remove(PostgresDatabase.class);
            throw e;
        }
    }

    @Override
    public void afterEach(ExtensionContext context) {
        PostgresDatabase database = context.getStore(NAMESPACE).remove(PostgresDatabase.class, PostgresDatabase.class);
        if (database != null) {
            database.close();
        }
    }

    /** The database of the test that is currently running. */
    public PostgresDatabase database(ExtensionContext context) {
        PostgresDatabase database = context.getStore(NAMESPACE).get(PostgresDatabase.class, PostgresDatabase.class);
        if (database == null) {
            throw new IllegalStateException("No database for " + context.getDisplayName() + "; it is created before each test");
        }
        return database;
    }

    @Override
    public boolean supportsParameter(ParameterContext parameterContext, ExtensionContext extensionContext) {
        return parameterContext.getParameter().getType() == PostgresDatabase.class;
    }

    @Override
    public Object resolveParameter(ParameterContext parameterContext, ExtensionContext extensionContext) {
        return database(extensionContext);
    }
}
