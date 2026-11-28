package io.github.khopland.pgtasks.junit;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.stream.Stream;

import javax.sql.DataSource;

import io.github.khopland.pgtasks.memory.InMemoryTaskStore;
import io.github.khopland.pgtasks.spi.ManualClock;
import io.github.khopland.pgtasks.spi.TaskStore;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.Extension;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.ParameterContext;
import org.junit.jupiter.api.extension.ParameterResolutionException;
import org.junit.jupiter.api.extension.ParameterResolver;
import org.junit.jupiter.api.extension.TestTemplateInvocationContext;
import org.junit.jupiter.api.extension.TestTemplateInvocationContextProvider;

/**
 * The runs of an {@link EveryStore} test: one per store. Postgres is found by name, so this
 * module doesn't depend on it: {@code pgtasks-postgres} for the store, {@code pgtasks-test} for
 * the embedded server. Registered by {@link EveryStore}; not for use on its own.
 */
public final class EveryStoreExtension implements TestTemplateInvocationContextProvider {

    /** Created by JUnit, for {@link EveryStore}. */
    public EveryStoreExtension() {
    }

    private static final String POSTGRES_STORE = "io.github.khopland.pgtasks.postgres.PostgresTaskStore";
    private static final String TEST_POSTGRES = "io.github.khopland.pgtasks.test.TestPostgres";

    @Override
    public boolean supportsTestTemplate(ExtensionContext context) {
        return context.getTestMethod().map(method -> method.isAnnotationPresent(EveryStore.class)).orElse(false);
    }

    @Override
    public Stream<TestTemplateInvocationContext> provideTestTemplateInvocationContexts(ExtensionContext context) {
        List<TestTemplateInvocationContext> runs = new ArrayList<>();
        runs.add(new Run(StoreKind.MEMORY));
        if (present(POSTGRES_STORE) && present(TEST_POSTGRES)) {
            runs.add(new Run(StoreKind.POSTGRES));
        }
        return runs.stream();
    }

    private static boolean present(String className) {
        try {
            Class.forName(className, false, EveryStoreExtension.class.getClassLoader());
            return true;
        } catch (ClassNotFoundException | LinkageError e) {
            return false;
        }
    }

    /** One run: its store, made when the test first asks for it and closed after the test. */
    private static final class Run implements TestTemplateInvocationContext, ParameterResolver, AfterEachCallback {

        private final StoreKind kind;
        private @Nullable TaskStore store;
        private @Nullable AutoCloseable database;

        Run(StoreKind kind) {
            this.kind = kind;
        }

        @Override
        public String getDisplayName(int invocationIndex) {
            return kind.name().toLowerCase(Locale.ROOT);
        }

        @Override
        public List<Extension> getAdditionalExtensions() {
            return List.of(this);
        }

        @Override
        public boolean supportsParameter(ParameterContext parameter, ExtensionContext context) {
            Class<?> type = parameter.getParameter().getType();
            return type == TaskStore.class || type == StoreKind.class;
        }

        @Override
        public Object resolveParameter(ParameterContext parameter, ExtensionContext context) {
            return parameter.getParameter().getType() == StoreKind.class ? kind : store();
        }

        private TaskStore store() {
            TaskStore made = store;
            if (made == null) {
                made = kind == StoreKind.MEMORY ? new InMemoryTaskStore(ManualClock.startingNow()) : postgres();
                store = made;
            }
            return made;
        }

        /** A Postgres store on a fresh database of the embedded server, its schema applied as the engine starts. */
        private TaskStore postgres() {
            try {
                Object created = Class.forName(TEST_POSTGRES).getMethod("createDatabase").invoke(null);
                database = (AutoCloseable) created;
                DataSource dataSource = (DataSource) created.getClass().getMethod("dataSource").invoke(created);
                return Class.forName(POSTGRES_STORE).asSubclass(TaskStore.class).getConstructor(DataSource.class).newInstance(dataSource);
            } catch (ReflectiveOperationException e) {
                throw new ParameterResolutionException("Could not start an embedded Postgres for the test: " + e, e);
            }
        }

        @Override
        public void afterEach(ExtensionContext context) throws Exception {
            store = null;
            AutoCloseable open = database;
            database = null;
            if (open != null) {
                open.close();
            }
        }
    }
}
