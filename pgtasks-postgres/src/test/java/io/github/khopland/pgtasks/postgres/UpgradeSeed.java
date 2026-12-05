package io.github.khopland.pgtasks.postgres;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.Outcome;
import io.github.khopland.pgtasks.Retention;
import io.github.khopland.pgtasks.admin.TaskQuery;
import io.github.khopland.pgtasks.spi.TaskStore.ClaimedTask;
import io.github.khopland.pgtasks.spi.TaskStore.CompleteRequest;
import io.github.khopland.pgtasks.spi.TaskStore.NewTask;
import io.github.khopland.pgtasks.spi.TaskStore.Resolution;
import io.github.khopland.pgtasks.test.tck.StoreFixture;

/**
 * Tasks in every state a release can leave behind, for {@link SchemaUpgradeTest}. Each task's
 * identifier names the state it is left in. Nothing here depends on when it is loaded: the
 * scheduled task and expiring extension entry wait a century, and everything else is due, finished
 * or claimed by a node whose heartbeat stops with the seed.
 *
 * <p>{@link SchemaSnapshot} runs this with a release's own code and dumps the rows, so a later
 * schema is tested against what that release wrote, not against what today's code would write.
 */
final class UpgradeSeed {

    static final String TOPIC = "upgrade";
    static final String NODE = "old-node";
    static final String KEY = "keyed-dedup";
    static final Map<String, String> HEADERS = Map.of("tenant", "north", "traceparent", "00-abc-def-01");

    /** Unfinished tasks the new schema must still run, by identifier. */
    static final List<String> UNFINISHED = List.of("ready", "keyed", "suspended", "dead", "retrying", "active", "superseding");

    private UpgradeSeed() {
    }

    static void seed(PostgresStoreFixture fixture) throws Exception {
        int topic = fixture.topic(TOPIC);
        int node = fixture.node(NODE);
        fixture.inTransaction(transaction -> {
            fixture.store().setRetention(transaction, topic, Map.of(Outcome.SUCCEEDED, Retention.ofDays(30)));
            fixture.store().setLastOutputRetention(transaction, topic, Duration.ofDays(90));
            return null;
        });

        // One at a time through a claim, so each claim takes exactly the task it finishes.
        // Record last output on "succeeded" so identifier_state is populated in the snapshot.
        finish(fixture, topic, node, "succeeded", Resolution.Finished.of(Outcome.SUCCEEDED, "v0"), true);
        finish(fixture, topic, node, "filtered", StoreFixture.filtered("not for us"), false);
        finish(fixture, topic, node, "dead", StoreFixture.deadLetter(), false);
        finish(fixture, topic, node, "retrying", StoreFixture.retrying(Duration.ofMillis(1)), false);

        // Evacuate one finished row into task_archive so upgrades cover archived history too.
        finish(fixture, topic, node, "archived", StoreFixture.succeeded(), false);
        fixture.database.execute(
            "INSERT INTO " + fixture.schema + ".task_archive SELECT * FROM " + fixture.schema + ".task"
                + " WHERE topic_id = " + topic + " AND identifier = 'archived';"
                + " DELETE FROM " + fixture.schema + ".task"
                + " WHERE topic_id = " + topic + " AND identifier = 'archived';");

        long toCancel = fixture.push(topic, "cancelled");
        fixture.inTransaction(transaction -> fixture.store().cancel(transaction, topic, TaskQuery.ids(List.of(toCancel)), 10));

        // Claimed and never completed: its node stops heartbeating, so a new node requeues it.
        fixture.push(topic, "active");
        fixture.claim(topic, node);

        fixture.push(topic, Insertion.APPEND, StoreFixture.task("superseding"));
        fixture.push(topic, Insertion.SUPERSEDE, StoreFixture.task("superseding"));
        fixture.push(topic, "ready");
        fixture.push(topic, Insertion.APPEND, NewTask.builder("keyed")
            .payload("{\"order\":7}", "com.example.Order")
            .reference("ref-7")
            .priority(5)
            .dedupKey(KEY)
            .headers(HEADERS)
            .build());
        fixture.push(topic, Insertion.APPEND, StoreFixture.suspended("suspended"));
        fixture.push(topic, Insertion.APPEND, StoreFixture.at("scheduled", Instant.now().plus(Duration.ofDays(36_500))));

        fixture.inTransaction(transaction -> {
            fixture.store().snapshotCounts(transaction);
            fixture.store().lead(transaction, "housekeeping", node, Duration.ofSeconds(30));
            fixture.store().putExtensionEntry(transaction, "seed", "permanent", "v1", 0L, null);
            fixture.store().putExtensionEntry(transaction, "seed", "expiring", "v1", 0L, Duration.ofDays(36_500));
            return null;
        });
    }

    private static void finish(PostgresStoreFixture fixture, int topic, int node, String identifier,
                               Resolution resolution, boolean keepLastOutput) throws Exception {
        fixture.push(topic, identifier);
        List<ClaimedTask> claimed = fixture.claim(topic, node);
        if (claimed.size() != 1 || !claimed.getFirst().identifier().equals(identifier)) {
            throw new IllegalStateException("Expected to claim only " + identifier + ", got " + claimed);
        }
        fixture.inTransaction(transaction -> {
            fixture.store().complete(transaction, CompleteRequest.of(topic, node,
                List.of(StoreFixture.completion(claimed.getFirst(), resolution))).withKeepLastOutput(keepLastOutput));
            return null;
        });
    }
}
