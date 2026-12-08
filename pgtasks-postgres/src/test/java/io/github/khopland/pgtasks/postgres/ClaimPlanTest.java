package io.github.khopland.pgtasks.postgres;

import java.sql.SQLException;
import java.time.Duration;
import java.util.Arrays;
import java.util.Map;

import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.Ordering;
import io.github.khopland.pgtasks.spi.TaskStore;
import io.github.khopland.pgtasks.spi.TaskStore.CompleteRequest;
import io.github.khopland.pgtasks.test.PostgresDatabase;
import io.github.khopland.pgtasks.test.PostgresExtension;
import io.github.khopland.pgtasks.test.tck.StoreFixture;

import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A topic that polled empty for a while must claim quickly once work arrives. With a cached
 * generic plan built while the queue was empty, claims were about 30 times slower (found by the
 * Phase 2 benchmark); claims are now planned for their actual parameters every time.
 */
class ClaimPlanTest {

    @RegisterExtension
    static PostgresExtension postgres = PostgresStoreFixture.extension();

    /**
     * A drain takes about a second on a laptop and up to nine on a busy CI runner, where an
     * 8-second limit failed a plan that was fine. A bad plan costs about 30 times as much, so
     * this still catches it on either.
     */
    private static final Duration SLOW = Duration.ofSeconds(20);

    @ParameterizedTest
    @EnumSource(value = Ordering.class, names = {"FIFO", "SINGULAR_BY_IDENTIFIER"})
    void claims_stay_fast_after_a_topic_sat_idle(Ordering ordering, PostgresDatabase database) throws SQLException {
        PostgresStoreFixture fixture = new PostgresStoreFixture(database);
        int topic = fixture.topic("topic");
        int node = fixture.node("node-a");
        for (int poll = 0; poll < 500; poll++) {
            assertThat(fixture.claim(topic, node, ordering, 100)).isEmpty();
        }
        TaskStore.NewTask[] burst = Arrays.stream(StoreFixture.many("t", 10_000))
            .map(task -> TaskStore.NewTask.builder("id-" + (task.identifier().hashCode() & 0x3ff)).build())
            .toArray(TaskStore.NewTask[]::new);
        fixture.push(topic, Insertion.APPEND, burst);

        long started = System.nanoTime();
        int claimed = 0;
        while (claimed < 10_000) {
            var tasks = fixture.claim(topic, node, ordering, 100);
            fixture.inTransaction(transaction -> {
                fixture.store().complete(transaction, CompleteRequest.of(topic, node, tasks.stream().map(task -> StoreFixture.completion(task, StoreFixture.succeeded())).toList()));
                return null;
            });
            claimed += tasks.size();
        }
        Duration elapsed = Duration.ofNanos(System.nanoTime() - started);

        assertThat(elapsed).as("draining 10,000 tasks after 500 idle polls").isLessThan(SLOW);
    }

    /**
     * A queue is often empty when autovacuum analyzes it: right after a burst drained. The
     * statistics then say the table is empty while it still has pages, so the planner expects
     * no rows at all until the next analyze. A per-identifier claim must still look up each
     * candidate's identifier instead of scanning every unfinished task for each candidate.
     */
    @ParameterizedTest
    @EnumSource(value = Ordering.class, names = {"SINGULAR_BY_IDENTIFIER", "SINGULAR_BY_IDENTIFIER_ON_FAILURE", "SINGULAR_BY_IDENTIFIER_UNTIL_SUCCESS"})
    void claims_stay_fast_after_the_queue_was_analyzed_empty(Ordering ordering, PostgresDatabase database) throws SQLException {
        PostgresStoreFixture fixture = new PostgresStoreFixture(database);
        int topic = fixture.topic("topic");
        int node = fixture.node("node-a");
        fixture.push(topic, Insertion.APPEND, StoreFixture.many("warm-up", 20_000));
        drain(fixture, topic, node, Ordering.FIFO, 20_000);
        database.execute("ANALYZE pgtasks.queue");
        TaskStore.NewTask[] burst = new TaskStore.NewTask[20_000];
        for (int index = 0; index < burst.length; index++) {
            burst[index] = StoreFixture.task("id-" + index % 5_000);
        }
        fixture.push(topic, Insertion.APPEND, burst);

        long started = System.nanoTime();
        drain(fixture, topic, node, ordering, 20_000);
        Duration elapsed = Duration.ofNanos(System.nanoTime() - started);

        assertThat(elapsed).as("draining 20,000 tasks for 5,000 identifiers on a queue analyzed while empty").isLessThan(SLOW);
    }

    /**
     * A grouped topic claims by walking its groups, so draining one must cost about the same as
     * an ungrouped one: one tenant with a tenth of the backlog and 2,000 with nine tasks each, with
     * and without a cap, on a queue analyzed while it was empty. (Capped, the big tenant's last
     * tasks come three per claim, as the cap says.)
     */
    @ParameterizedTest
    @CsvSource({"FIFO, 0", "FIFO, 3", "SINGULAR_BY_IDENTIFIER, 0", "SINGULAR_BY_IDENTIFIER, 3"})
    void grouped_claims_stay_fast(Ordering ordering, int cap, PostgresDatabase database) throws SQLException {
        PostgresStoreFixture fixture = new PostgresStoreFixture(database);
        int topic = fixture.topic("topic");
        int node = fixture.node("node-a");
        fixture.push(topic, Insertion.APPEND, StoreFixture.many("warm-up", 20_000));
        drain(fixture, topic, node, Ordering.FIFO, 20_000);
        database.execute("ANALYZE pgtasks.queue");
        TaskStore.NewTask[] burst = new TaskStore.NewTask[20_000];
        for (int index = 0; index < burst.length; index++) {
            burst[index] = StoreFixture.grouped("id-" + index % 5_000, index % 10 == 0 ? "tenant-big" : "tenant-" + index % 2_000);
        }
        fixture.push(topic, Insertion.APPEND, burst);

        long started = System.nanoTime();
        String cursor = null;
        int claimed = 0;
        while (claimed < 20_000) {
            TaskStore.Claim claim = fixture.claim(TaskStore.ClaimRequest.of(topic, node, ordering, 100).withGroupCursor(cursor).withMaxActivePerGroup(cap));
            cursor = claim.groupCursor();
            fixture.inTransaction(transaction -> {
                fixture.store().complete(transaction, CompleteRequest.of(topic, node, claim.tasks().stream().map(task -> StoreFixture.completion(task, StoreFixture.succeeded())).toList()));
                return null;
            });
            claimed += claim.tasks().size();
        }
        Duration elapsed = Duration.ofNanos(System.nanoTime() - started);

        assertThat(elapsed).as("draining 20,000 tasks of 2,001 groups on a queue analyzed while empty").isLessThan(SLOW);
    }

    private static void drain(PostgresStoreFixture fixture, int topic, int node, Ordering ordering, int count) throws SQLException {
        int claimed = 0;
        while (claimed < count) {
            var tasks = fixture.claim(topic, node, ordering, 100);
            fixture.inTransaction(transaction -> {
                fixture.store().complete(transaction, CompleteRequest.of(topic, node, tasks.stream().map(task -> StoreFixture.completion(task, StoreFixture.succeeded())).toList()));
                return null;
            });
            claimed += tasks.size();
        }
    }
}
