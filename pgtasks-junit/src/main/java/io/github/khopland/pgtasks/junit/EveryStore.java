package io.github.khopland.pgtasks.junit;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.api.extension.ExtendWith;

/**
 * Runs a test once on each store an extension meets: the in-memory store, with a
 * {@link io.github.khopland.pgtasks.spi.ManualClock}, and Postgres, on a database of its own on an
 * embedded server, when {@code pgtasks-postgres} and {@code pgtasks-test} are on the test class
 * path (without them, only in memory). The test takes the run's store as a
 * {@link io.github.khopland.pgtasks.spi.TaskStore} parameter, a fresh one each run, and builds its
 * engines on it, several for several nodes; the store is closed after the test.
 *
 * <pre>{@code
 * @EveryStore
 * void counts_each_tenants_pushes(TaskStore store) {
 *     try (TaskEngine engine = TaskEngine.builder().store(store).extension(new TenantQuota())
 *             .configure("orders", tasks -> tasks.eachTask(ORDERS, order -> { })).build().start()) {
 *         ...
 *     }
 * }
 * }</pre>
 *
 * Time can only be moved on the in-memory store: a test that jumps the clock checks
 * {@code store.clock() instanceof ManualClock}, or takes a {@link StoreKind} parameter.
 */
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
@Documented
@TestTemplate
@ExtendWith(EveryStoreExtension.class)
public @interface EveryStore {
}
