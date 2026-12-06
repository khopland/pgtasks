package io.github.khopland.pgtasks.test.tck;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.Ordering;
import io.github.khopland.pgtasks.Outcome;
import io.github.khopland.pgtasks.Pushed;
import io.github.khopland.pgtasks.Retention;
import io.github.khopland.pgtasks.admin.NodeView;
import io.github.khopland.pgtasks.admin.TopicSnapshot;
import io.github.khopland.pgtasks.spi.TaskStore.ClaimedTask;
import io.github.khopland.pgtasks.spi.TaskStore;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** TCK: leadership of cluster-wide jobs, retention and count snapshots. */
public abstract class HousekeepingTck extends StoreTck {

    private static final Duration TERM = Duration.ofSeconds(10);

    private static boolean lead(StoreFixture fixture, String name, int node) throws Exception {
        return fixture.inTransaction(transaction -> fixture.store().lead(transaction, name, node, TERM));
    }

    @Test
    void one_leader_at_a_time() throws Exception {
        StoreFixture fixture = fixture();
        int nodeA = fixture.node("node-a"), nodeB = fixture.node("node-b");

        assertThat(lead(fixture, "housekeeping", nodeA)).isTrue();
        assertThat(lead(fixture, "housekeeping", nodeB)).as("held by A").isFalse();
        assertThat(lead(fixture, "something-else", nodeB)).as("another lease").isTrue();
        assertThat(lead(fixture, "housekeeping", nodeA)).as("A renews").isTrue();

        fixture.inTransaction(transaction -> {
            fixture.store().resign(transaction, "housekeeping", nodeB);
            return null;
        });
        assertThat(lead(fixture, "housekeeping", nodeB)).as("B can't resign A's lease").isFalse();
        fixture.inTransaction(transaction -> {
            fixture.store().resign(transaction, "housekeeping", nodeA);
            return null;
        });
        assertThat(lead(fixture, "housekeeping", nodeB)).as("free once A resigned").isTrue();
        assertThat(lead(fixture, "housekeeping", nodeA)).isFalse();
    }

    @Test
    void a_lease_whose_term_ran_out_goes_to_the_next_node() throws Exception {
        StoreFixture fixture = fixture();
        int nodeA = fixture.node("node-a"), nodeB = fixture.node("node-b");
        assertThat(lead(fixture, "housekeeping", nodeA)).isTrue();

        fixture.advance(TERM.minusSeconds(2));
        assertThat(lead(fixture, "housekeeping", nodeB)).as("A's term hasn't run out").isFalse();

        fixture.advance(Duration.ofSeconds(4));
        assertThat(lead(fixture, "housekeeping", nodeB)).as("A stopped renewing").isTrue();
        assertThat(lead(fixture, "housekeeping", nodeA)).as("A lost it").isFalse();
    }

    @Test
    void a_lease_taken_in_a_rolled_back_transaction_is_not_held() throws Exception {
        StoreFixture fixture = fixture();
        int nodeA = fixture.node("node-a"), nodeB = fixture.node("node-b");
        try (var transaction = fixture.store().begin()) {
            assertThat(fixture.store().lead(transaction, "housekeeping", nodeA, TERM)).isTrue();
            transaction.rollback();
        }
        assertThat(lead(fixture, "housekeeping", nodeB)).isTrue();
    }

    @Test
    void retention_deletes_only_finished_tasks_with_that_outcome_completed_before_the_cutoff() throws Exception {
        StoreFixture fixture = fixture();
        int topic = fixture.topic("topic");
        int node = fixture.node("node-a");
        long old = fixture.push(topic, "old");
        fixture.complete(topic, node, fixture.claim(topic, node).getFirst(), StoreFixture.succeeded());
        long filtered = fixture.push(topic, "filtered");
        fixture.complete(topic, node, fixture.claim(topic, node).getFirst(), StoreFixture.filtered("x"));
        long dead = fixture.push(topic, "dead");
        fixture.complete(topic, node, fixture.claim(topic, node).getFirst(), StoreFixture.deadLetter());
        long waiting = fixture.push(topic, "waiting");
        Instant cutoff = fixture.store().clock().instant().plusSeconds(1);
        fixture.advance(Duration.ofSeconds(2));
        long recent = fixture.push(topic, "recent");
        fixture.complete(topic, node, fixture.claim(topic, node).stream().filter(task -> task.id() == recent).findFirst().orElseThrow(), StoreFixture.succeeded());

        int deleted = fixture.inTransaction(transaction -> fixture.store().purge(transaction, topic, Outcome.SUCCEEDED, cutoff.plusSeconds(60), 100));

        assertThat(deleted).isEqualTo(2);
        assertThat(fixture.state(old)).isNull();
        assertThat(fixture.state(recent)).as("completed after the cutoff in store time, then backdated").isNull();
        assertThat(fixture.state(filtered)).isEqualTo("filtered");
        assertThat(fixture.state(dead)).as("dead letters are unfinished").isEqualTo("dead_letter");
        assertThat(fixture.state(waiting)).isNotNull();
    }

    @Test
    void retention_respects_the_cutoff_and_the_limit() throws Exception {
        StoreFixture fixture = fixture();
        int topic = fixture.topic("topic");
        int node = fixture.node("node-a");
        fixture.push(topic, Insertion.APPEND, StoreFixture.many("t", 5));
        for (var task : fixture.claim(topic, node)) {
            fixture.complete(topic, node, task, StoreFixture.succeeded());
        }
        Instant beforeCompletion = fixture.store().clock().instant().minusSeconds(60);

        int none = fixture.inTransaction(transaction -> fixture.store().purge(transaction, topic, Outcome.SUCCEEDED, beforeCompletion, 100));
        int limited = fixture.inTransaction(transaction -> fixture.store().purge(transaction, topic, Outcome.SUCCEEDED, Instant.now().plusSeconds(3600), 2));
        int rest = fixture.inTransaction(transaction -> fixture.store().purge(transaction, topic, Outcome.SUCCEEDED, Instant.now().plusSeconds(3600), 100));
        assertThat(none).isZero();
        assertThat(limited).isEqualTo(2);
        assertThat(rest).isEqualTo(3);
    }

    @Test
    void retention_is_recorded_per_topic_and_the_last_setting_wins() throws Exception {
        StoreFixture fixture = fixture();
        int first = fixture.topic("first"), second = fixture.topic("second");
        fixture.topic("unset");
        int empty = fixture.topic("empty");
        Map<Outcome, Retention> kept = Map.of(
            Outcome.SUCCEEDED, Retention.ofDays(30),
            Outcome.FILTERED, Retention.of(Duration.ofHours(6)),
            Outcome.REDUNDANT, Retention.none());
        fixture.inTransaction(transaction -> {
            fixture.store().setRetention(transaction, first, kept);
            fixture.store().setRetention(transaction, second, Map.of(Outcome.SUCCEEDED, Retention.ofDays(365)));
            fixture.store().setRetention(transaction, second, Map.of(Outcome.FAILED, Retention.ofDays(540), Outcome.SUCCEEDED, Retention.forever()));
            fixture.store().setRetention(transaction, empty, Map.of());
            return null;
        });

        Map<Integer, Map<Outcome, Retention>> retention = fixture.inTransaction(transaction -> fixture.store().retention(transaction));

        assertThat(retention).as("topics without finite/zero retention aren't listed").containsOnlyKeys(first, second);
        assertThat(retention.get(first)).isEqualTo(kept);
        assertThat(retention.get(second)).isEqualTo(Map.of(Outcome.FAILED, Retention.ofDays(540)));
    }

    @Test
    void retention_set_in_a_rolled_back_transaction_is_not_recorded() throws Exception {
        StoreFixture fixture = fixture();
        int topic = fixture.topic("topic");
        try (var transaction = fixture.store().begin()) {
            fixture.store().setRetention(transaction, topic, Map.of(Outcome.SUCCEEDED, Retention.ofDays(1)));
            transaction.rollback();
        }
        Map<Integer, Map<Outcome, Retention>> retention = fixture.inTransaction(transaction -> fixture.store().retention(transaction));
        assertThat(retention).isEmpty();
    }

    @Test
    void maintain_history_applies_finite_retention_including_sub_day_durations() throws Exception {
        StoreFixture fixture = fixture();
        int topic = fixture.topic("topic");
        int node = fixture.node("node-a");
        fixture.inTransaction(transaction -> {
            fixture.store().setRetention(transaction, topic, Map.of(
                Outcome.SUCCEEDED, Retention.of(Duration.ofHours(2)),
                Outcome.FAILED, Retention.forever()));
            return null;
        });
        long expired = fixture.push(topic, "old");
        fixture.complete(topic, node, fixture.claim(topic, node).getFirst(), StoreFixture.succeeded());
        fixture.advance(Duration.ofHours(3));
        long fresh = fixture.push(topic, "fresh");
        fixture.complete(topic, node, fixture.claim(topic, node).getFirst(), StoreFixture.succeeded());

        TaskStore.MaintenanceReport report = fixture.store().maintainHistory(fixture.store().clock().instant(), Duration.ofSeconds(10), () -> true);
        assertThat(report.completedWithinBudget()).isTrue();
        assertThat(fixture.view(expired)).isEmpty();
        assertThat(fixture.view(fresh)).isPresent();
    }

    @Test
    void nodes_dead_for_long_and_holding_nothing_are_forgotten() throws Exception {
        StoreFixture fixture = fixture();
        int topic = fixture.topic("topic");
        int idle = fixture.node("idle"), claiming = fixture.node("claiming"), alive = fixture.node("alive");
        fixture.push(topic, "a");
        fixture.claim(topic, claiming);
        fixture.advance(Duration.ofDays(4));
        fixture.heartbeat(alive);

        int deleted = fixture.inTransaction(transaction -> fixture.store().deleteDeadNodes(transaction, Duration.ofDays(3)));

        assertThat(deleted).as("only the idle one: the other still holds a claim").isEqualTo(1);
        int again = fixture.inTransaction(transaction -> fixture.store().deleteDeadNodes(transaction, Duration.ofDays(3)));
        assertThat(again).isZero();
        assertThat(idle).isNotEqualTo(alive);
    }

    @Test
    void a_stopped_node_is_forgotten_at_once_unless_it_still_holds_claims() throws Exception {
        StoreFixture fixture = fixture();
        int topic = fixture.topic("topic");
        int stopped = fixture.node("stopped"), claiming = fixture.node("claiming");
        fixture.push(topic, "a");
        fixture.claim(topic, claiming);

        boolean first = fixture.inTransaction(transaction -> fixture.store().deregisterNode(transaction, stopped));
        boolean holding = fixture.inTransaction(transaction -> fixture.store().deregisterNode(transaction, claiming));
        boolean again = fixture.inTransaction(transaction -> fixture.store().deregisterNode(transaction, stopped));

        assertThat(first).isTrue();
        assertThat(holding).as("its claims keep it until it counts as dead").isFalse();
        assertThat(again).as("already gone").isFalse();
        List<NodeView> left = fixture.inTransaction(transaction -> fixture.store().nodes(transaction));
        assertThat(left).extracting(NodeView::name).containsExactly("claiming");
        assertThat(fixture.heartbeat(stopped)).as("a node that heartbeats after it was forgotten must register again").isFalse();
    }

    /**
     * A node can claim between being forgotten and registering again (a clock that jumped days in a
     * test, a node that slept through it): the claim must fail rather than give the task to a node
     * whose completion will be thrown away as stale and whose claims no one will requeue.
     */
    @Test
    void a_forgotten_node_claims_nothing() throws Exception {
        StoreFixture fixture = fixture();
        int topic = fixture.topic("topic");
        int forgotten = fixture.node("forgotten");
        long task = fixture.push(topic, "a");
        boolean deregistered = fixture.inTransaction(transaction -> fixture.store().deregisterNode(transaction, forgotten));
        assertThat(deregistered).isTrue();

        assertThatThrownBy(() -> fixture.claim(topic, forgotten)).isInstanceOf(SQLException.class)
            .extracting(e -> ((SQLException) e).getSQLState()).isEqualTo("23503");

        assertThat(fixture.state(task)).isEqualTo("ready");
        assertThat(fixture.claim(topic, fixture.node("registered again"))).extracting(ClaimedTask::id).containsExactly(task);
    }

    @Test
    void nodes_are_listed_with_the_leases_they_hold() throws Exception {
        StoreFixture fixture = fixture();
        int nodeA = fixture.node("node-a"), nodeB = fixture.node("node-b");
        assertThat(lead(fixture, "housekeeping", nodeA)).isTrue();
        assertThat(lead(fixture, "schedules", nodeA)).isTrue();
        fixture.advance(Duration.ofSeconds(5));
        fixture.heartbeat(nodeB);

        List<NodeView> nodes = fixture.inTransaction(transaction -> fixture.store().nodes(transaction))
            .stream().filter(node -> node.id() == nodeA || node.id() == nodeB).toList();

        assertThat(nodes).extracting(NodeView::id).containsExactly(Math.min(nodeA, nodeB), Math.max(nodeA, nodeB));
        NodeView a = nodes.stream().filter(node -> node.id() == nodeA).findFirst().orElseThrow();
        NodeView b = nodes.stream().filter(node -> node.id() == nodeB).findFirst().orElseThrow();
        assertThat(a.name()).isEqualTo("node-a");
        assertThat(a.leases()).containsExactly("housekeeping", "schedules");
        assertThat(b.leases()).isEmpty();
        assertThat(b.heartbeatAt()).as("B's heartbeat is later").isAfter(a.heartbeatAt());

        fixture.advance(TERM);
        List<NodeView> later = fixture.inTransaction(transaction -> fixture.store().nodes(transaction));
        assertThat(later.stream().filter(node -> node.id() == nodeA).findFirst().orElseThrow().leases())
            .as("a lease whose term ran out isn't held").isEmpty();
    }

    @Test
    void count_snapshots_record_every_topic() throws Exception {
        StoreFixture fixture = fixture();
        int topic = fixture.topic("busy");
        fixture.topic("idle");
        int node = fixture.node("node-a");
        List<Pushed> pushed = fixture.push(topic, Insertion.APPEND, StoreFixture.many("t", 3));
        fixture.claim(topic, node, Ordering.FIFO, 1);

        fixture.inTransaction(transaction -> {
            fixture.store().snapshotCounts(transaction);
            return null;
        });
        // Only this test's topics: a store's test may keep others in the background.
        List<TopicSnapshot> snapshots = fixture.inTransaction(transaction -> fixture.store().snapshots(transaction)).stream()
            .filter(snapshot -> List.of("busy", "idle").contains(snapshot.topic()))
            .toList();

        assertThat(snapshots).extracting(TopicSnapshot::topic).containsExactly("busy", "idle");
        assertThat(snapshots.getFirst().counts().ready()).isEqualTo(2);
        assertThat(snapshots.getFirst().counts().active()).isEqualTo(1);
        assertThat(snapshots.get(1).counts().total()).isZero();
        assertThat(snapshots.getFirst().takenAt()).isNotNull();
        // The first task is claimed, so the oldest ready one is the second.
        assertThat(snapshots.getFirst().counts().oldestReadyAt()).isEqualTo(fixture.view(StoreFixture.id(pushed.get(1))).orElseThrow().createdAt());
        assertThat(snapshots.get(1).counts().oldestReadyAt()).isNull();
    }
}
