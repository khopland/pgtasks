package io.github.khopland.pgtasks.spring;

import org.jspecify.annotations.Nullable;
import org.springframework.aot.hint.MemberCategory;
import org.springframework.aot.hint.RuntimeHints;
import org.springframework.aot.hint.RuntimeHintsRegistrar;
import org.springframework.aot.hint.TypeReference;

/**
 * Spring AOT / GraalVM Native Image hints for pgtasks: registers the SQL schema scripts, dashboard
 * static assets, {@link java.util.ServiceLoader} store provider metadata, and reflective lookups
 * used at runtime.
 */
final class TaskRuntimeHints implements RuntimeHintsRegistrar {

    @Override
    public void registerHints(RuntimeHints hints, @Nullable ClassLoader classLoader) {
        hints.resources()
            .registerPattern("io/github/khopland/pgtasks/postgres/db/*")
            .registerPattern("META-INF/pgtasks/dashboard/*")
            .registerPattern("META-INF/services/io.github.khopland.pgtasks.spi.StoreProvider")
            .registerPattern("META-INF/services/io.github.khopland.pgtasks.spi.StoreCapability");

        hints.reflection()
            .registerType(
                TypeReference.of("io.github.khopland.pgtasks.postgres.PostgresStoreProvider"),
                MemberCategory.INVOKE_PUBLIC_CONSTRUCTORS)
            .registerType(
                TypeReference.of("com.zaxxer.hikari.HikariDataSource"),
                MemberCategory.INVOKE_PUBLIC_METHODS)
            .registerType(
                TypeReference.of("org.springframework.security.web.csrf.CsrfToken"),
                MemberCategory.INVOKE_PUBLIC_METHODS);
    }
}
