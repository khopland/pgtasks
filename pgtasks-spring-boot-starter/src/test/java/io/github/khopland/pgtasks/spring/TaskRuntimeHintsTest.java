package io.github.khopland.pgtasks.spring;

import org.junit.jupiter.api.Test;
import org.springframework.aot.hint.RuntimeHints;
import org.springframework.aot.hint.TypeReference;
import org.springframework.aot.hint.predicate.RuntimeHintsPredicates;

import static org.assertj.core.api.Assertions.assertThat;

class TaskRuntimeHintsTest {

    @Test
    void registers_sql_dashboard_service_loader_and_reflection_hints() {
        RuntimeHints hints = new RuntimeHints();
        new TaskRuntimeHints().registerHints(hints, TaskRuntimeHintsTest.class.getClassLoader());

        assertThat(RuntimeHintsPredicates.resource().forResource("io/github/khopland/pgtasks/postgres/db/V001__tasks_schema.sql"))
            .accepts(hints);
        assertThat(RuntimeHintsPredicates.resource().forResource("io/github/khopland/pgtasks/postgres/db/R__task_view.sql"))
            .accepts(hints);
        assertThat(RuntimeHintsPredicates.resource().forResource("META-INF/pgtasks/dashboard/app.js"))
            .accepts(hints);
        assertThat(RuntimeHintsPredicates.resource().forResource("META-INF/pgtasks/dashboard/index.html"))
            .accepts(hints);
        assertThat(RuntimeHintsPredicates.resource().forResource("META-INF/services/io.github.khopland.pgtasks.spi.StoreProvider"))
            .accepts(hints);
        assertThat(RuntimeHintsPredicates.resource().forResource("META-INF/services/io.github.khopland.pgtasks.spi.StoreCapability"))
            .accepts(hints);

        assertThat(RuntimeHintsPredicates.reflection()
            .onConstructorInvocation(io.github.khopland.pgtasks.postgres.PostgresStoreProvider.class.getConstructors()[0]))
            .accepts(hints);
        assertThat(hints.reflection().getTypeHint(TypeReference.of("com.zaxxer.hikari.HikariDataSource")))
            .isNotNull();
        assertThat(hints.reflection().getTypeHint(TypeReference.of("org.springframework.security.web.csrf.CsrfToken")))
            .isNotNull();
    }
}
