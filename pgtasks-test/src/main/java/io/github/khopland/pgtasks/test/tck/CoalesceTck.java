package io.github.khopland.pgtasks.test.tck;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.Ordering;
import io.github.khopland.pgtasks.Outcome;
import io.github.khopland.pgtasks.admin.TaskView;
import io.github.khopland.pgtasks.spi.Notifier;
import io.github.khopland.pgtasks.spi.StoreTransaction;
import io.github.khopland.pgtasks.spi.TaskStore;
import io.github.khopland.pgtasks.spi.TaskStore.ClaimRequest;
import io.github.khopland.pgtasks.spi.TaskStore.ClaimedTask;
import io.github.khopland.pgtasks.spi.TaskStore.NewTask;
import io.github.khopland.pgtasks.spi.TaskStore.Resolution;
import io.github.khopland.pgtasks.spi.TaskStore.WaitingTask;
import io.github.khopland.pgtasks.spi.TaskStore.WakeUp;

import org.junit.jupiter.api.Test;

import static io.github.khopland.pgtasks.test.tck.StoreFixture.delayed;
import static io.github.khopland.pgtasks.test.tck.StoreFixture.suspended;
import static io.github.khopland.pgtasks.test.tck.StoreFixture.task;
import static org.assertj.core.api.Assertions.assertThat;

/** TCK: in-place coalescing primitives and per-identifier last-output carry-over. */
public abstract class CoalesceTck extends StoreTck {

    private int topic, other, node;

    private StoreFixture setUp() throws SQLException {
        StoreFixture fixture = fixture();
        topic = fixture.topic("topic");
        other = fixture.topic("other");
        node = fixture.node("node-a");
        return fixture;
    }

    @Test
    void updates_ready_scheduled_and_retrying_tasks_in_place_and_resets_error_backoff() throws Exception {
        StoreFixture fixture = setUp();

        // Ready task updated in place.
        long readyId = fixture.push(topic, "entity-1");
        boolean updatedReady = fixture.inTransaction(transaction -> {
            fixture.store().lockIdentifiers(transaction, topic, List.of("entity-1"));
            WaitingTask waiting = fixture.store().lockWaiting(transaction, topic, "entity-1").orElseThrow();
            assertThat(waiting.id()).isEqualTo(readyId);
            assertThat(waiting.payload()).isEqualTo("payload-entity-1");
            NewTask replacement = NewTask.builder("entity-1")
                .payload("v2", "text/plain")
                .reference("ref-2")
                .priority(7)
                .headers(Map.of("k", "v2"))
                .build();
            return fixture.store().updateWaiting(transaction, topic, waiting.id(), replacement, WakeUp.AT_COMMIT);
        });
        assertThat(updatedReady).isTrue();
        TaskView readyView = fixture.view(readyId).orElseThrow();
        assertThat(readyView.state()).isEqualTo("ready");
        assertThat(readyView.payload()).isEqualTo("v2");
        assertThat(readyView.payloadType()).isEqualTo("text/plain");
        assertThat(readyView.reference()).isEqualTo("ref-2");
        assertThat(readyView.priority()).isEqualTo(7);
        assertThat(readyView.headers()).containsExactly(Map.entry("k", "v2"));

        // Scheduled task updated to ready wakes listeners.
        long scheduledId = StoreFixture.id(fixture.push(topic, Insertion.APPEND, delayed("entity-2", Duration.ofHours(1))).getFirst());
        assertThat(fixture.state(scheduledId)).isEqualTo("scheduled");
        CountDownLatch woken = new CountDownLatch(1);
        Notifier notifier = fixture.store().notifier();
        try {
            if (notifier != null) {
                notifier.start(new Notifier.Listener() {
                    @Override
                    public void ready(int topicId) {
                        if (topicId == topic) {
                            woken.countDown();
                        }
                    }

                    @Override
                    public void notified(String channel, String payload) {
                    }

                    @Override
                    public void missed() {
                    }
                }, Set.of());
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (!notifier.connected() && System.nanoTime() < deadline) {
                    Thread.sleep(10);
                }
                assertThat(notifier.connected()).as("notifier connected").isTrue();
            }
            boolean updatedScheduled = fixture.inTransaction(transaction -> {
                fixture.store().lockIdentifiers(transaction, topic, List.of("entity-2"));
                WaitingTask waiting = fixture.store().lockWaiting(transaction, topic, "entity-2").orElseThrow();
                assertThat(waiting.id()).isEqualTo(scheduledId);
                return fixture.store().updateWaiting(transaction, topic, waiting.id(), task("entity-2"), WakeUp.AT_COMMIT);
            });
            assertThat(updatedScheduled).isTrue();
            if (notifier != null) {
                assertThat(woken.await(5, TimeUnit.SECONDS)).as("woke workers when scheduled task became ready").isTrue();
            }
        } finally {
            if (notifier != null) {
                notifier.close();
            }
        }
        TaskView scheduledView = fixture.view(scheduledId).orElseThrow();
        assertThat(scheduledView.state()).isEqualTo("ready");
        assertThat(scheduledView.runAt()).isNull();

        // Retrying task updated to ready resets failures and firstFailedAt while preserving attempt for fencing.
        long retryingId = fixture.push(topic, "entity-3");
        ClaimedTask claimed = fixture.claim(topic, node, Ordering.FIFO, 100).stream()
            .filter(t -> t.id() == retryingId).findFirst().orElseThrow();
        fixture.complete(topic, node, claimed, StoreFixture.retrying(Duration.ofHours(2)));
        TaskView beforeRetryUpdate = fixture.view(retryingId).orElseThrow();
        assertThat(beforeRetryUpdate.state()).isEqualTo("retrying");
        assertThat(beforeRetryUpdate.failures()).isEqualTo(1);
        assertThat(beforeRetryUpdate.firstFailedAt()).isNotNull();
        assertThat(beforeRetryUpdate.attempt()).isEqualTo(1);

        boolean updatedRetrying = fixture.inTransaction(transaction -> {
            fixture.store().lockIdentifiers(transaction, topic, List.of("entity-3"));
            WaitingTask waiting = fixture.store().lockWaiting(transaction, topic, "entity-3").orElseThrow();
            assertThat(waiting.id()).isEqualTo(retryingId);
            NewTask fresh = NewTask.builder("entity-3").payload("fresh-data", null).priority(3).build();
            return fixture.store().updateWaiting(transaction, topic, waiting.id(), fresh, WakeUp.AT_COMMIT);
        });
        assertThat(updatedRetrying).isTrue();
        TaskView afterRetryUpdate = fixture.view(retryingId).orElseThrow();
        assertThat(afterRetryUpdate.state()).isEqualTo("ready");
        assertThat(afterRetryUpdate.runAt()).isNull();
        assertThat(afterRetryUpdate.failures()).isZero();
        assertThat(afterRetryUpdate.firstFailedAt()).isNull();
        assertThat(afterRetryUpdate.attempt()).as("attempt stays monotonic for fencing").isEqualTo(1);
        assertThat(afterRetryUpdate.payload()).isEqualTo("fresh-data");
        assertThat(afterRetryUpdate.priority()).isEqualTo(3);
    }

    @Test
    void lock_waiting_ignores_active_suspended_dead_letter_and_other_topics() throws SQLException {
        StoreFixture fixture = setUp();
        long activeId = fixture.push(topic, "a");
        fixture.claim(topic, node);
        long suspendedId = StoreFixture.id(fixture.push(topic, Insertion.APPEND, suspended("a")).getFirst());
        long deadId = fixture.push(topic, "dead");
        fixture.complete(topic, node, fixture.claim(topic, node).getFirst(), StoreFixture.deadLetter());
        fixture.push(other, "a");

        Optional<WaitingTask> noneForA = fixture.inTransaction(transaction -> {
            fixture.store().lockIdentifiers(transaction, topic, List.of("a"));
            return fixture.store().lockWaiting(transaction, topic, "a");
        });
        Optional<WaitingTask> noneForDead = fixture.inTransaction(transaction -> {
            fixture.store().lockIdentifiers(transaction, topic, List.of("dead"));
            return fixture.store().lockWaiting(transaction, topic, "dead");
        });

        assertThat(noneForA).isEmpty();
        assertThat(noneForDead).isEmpty();
        assertThat(fixture.state(activeId)).isEqualTo("active");
        assertThat(fixture.state(suspendedId)).isEqualTo("suspended");
        assertThat(fixture.state(deadId)).isEqualTo("dead_letter");

        // When multiple waiting tasks exist for one identifier, lockWaiting picks the latest.
        long older = fixture.push(topic, "multi");
        long newer = fixture.push(topic, "multi");
        WaitingTask latest = fixture.inTransaction(transaction -> {
            fixture.store().lockIdentifiers(transaction, topic, List.of("multi"));
            return fixture.store().lockWaiting(transaction, topic, "multi");
        }).orElseThrow();
        assertThat(latest.id()).isEqualTo(newer);
        assertThat(latest.id()).isGreaterThan(older);
    }

    @Test
    void twenty_in_place_updates_create_no_extra_tasks() throws SQLException {
        StoreFixture fixture = setUp();
        long id = fixture.push(topic, "hot");
        for (int i = 1; i <= 20; i++) {
            int version = i;
            boolean updated = fixture.inTransaction(transaction -> {
                fixture.store().lockIdentifiers(transaction, topic, List.of("hot"));
                WaitingTask waiting = fixture.store().lockWaiting(transaction, topic, "hot").orElseThrow();
                assertThat(waiting.id()).isEqualTo(id);
                NewTask replacement = NewTask.builder("hot").payload("v" + version, null).priority(version).build();
                return fixture.store().updateWaiting(transaction, topic, waiting.id(), replacement, WakeUp.BY_CALLER);
            });
            assertThat(updated).isTrue();
        }
        assertThat(fixture.counts(topic).ready()).isEqualTo(1);
        TaskView view = fixture.view(id).orElseThrow();
        assertThat(view.payload()).isEqualTo("v20");
        assertThat(view.priority()).isEqualTo(20);
    }

    @Test
    void lock_waiting_waits_behind_in_flight_claim_and_sees_task_become_active() throws Exception {
        StoreFixture fixture = setUp();
        long id = fixture.push(topic, "race");
        CountDownLatch claimedInTx = new CountDownLatch(1);
        CountDownLatch allowClaimCommit = new CountDownLatch(1);

        CompletableFuture<ClaimedTask> claiming = CompletableFuture.supplyAsync(() -> {
            try (StoreTransaction tx = fixture.store().begin()) {
                ClaimedTask task = fixture.store().claim(tx, ClaimRequest.of(topic, node, Ordering.SINGULAR_BY_IDENTIFIER, 10)).tasks().getFirst();
                claimedInTx.countDown();
                assertThat(allowClaimCommit.await(10, TimeUnit.SECONDS)).isTrue();
                tx.commit();
                return task;
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        });
        assertThat(claimedInTx.await(5, TimeUnit.SECONDS)).isTrue();

        CompletableFuture<Optional<WaitingTask>> producer = CompletableFuture.supplyAsync(() -> {
            try (StoreTransaction tx = fixture.store().begin()) {
                fixture.store().lockIdentifiers(tx, topic, List.of("race"));
                Optional<WaitingTask> found = fixture.store().lockWaiting(tx, topic, "race");
                tx.commit();
                return found;
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        });
        Thread.sleep(250);
        assertThat(producer).as("producer waits for the in-flight claim to commit").isNotDone();
        allowClaimCommit.countDown();

        ClaimedTask claimed = claiming.get(10, TimeUnit.SECONDS);
        assertThat(claimed.id()).isEqualTo(id);
        assertThat(producer.get(10, TimeUnit.SECONDS))
            .as("after claim commits, READ COMMITTED re-evaluation sees the task is active and returns empty")
            .isEmpty();
        assertThat(fixture.state(id)).isEqualTo("active");
    }

    @Test
    void keep_last_output_persists_across_tasks_and_purge_and_respects_flag() throws SQLException {
        StoreFixture fixture = setUp();
        fixture.push(topic, "entity");
        ClaimedTask first = fixture.inTransaction(tx -> fixture.store()
            .claim(tx, ClaimRequest.of(topic, node, Ordering.SINGULAR_BY_IDENTIFIER, 10).withIncludePreviousOutput(true)).tasks()).getFirst();
        assertThat(first.previousOutput()).isNull();

        // Complete with output and keepLastOutput = true.
        fixture.inTransaction(tx -> {
            fixture.store().complete(tx, topic, node,
                List.of(StoreFixture.completion(first, Resolution.Finished.of(Outcome.SUCCEEDED, "v1"))), true);
            return null;
        });

        // Even after finished history is purged, identifier_state preserves the output.
        Instant cutoff = fixture.store().clock().instant().plusSeconds(60);
        int purged = fixture.inTransaction(tx -> fixture.store().purge(tx, topic, Outcome.SUCCEEDED, cutoff, 100));
        assertThat(purged).isEqualTo(1);
        assertThat(fixture.view(first.id())).isEmpty();

        // Claim with includePreviousOutput = false leaves previousOutput null; with true populates "v1".
        fixture.push(topic, "entity");
        ClaimedTask withoutFlag = fixture.claim(topic, node, Ordering.SINGULAR_BY_IDENTIFIER, 10).getFirst();
        assertThat(withoutFlag.previousOutput()).isNull();
        // Completing with null output does not wipe out "v1".
        fixture.inTransaction(tx -> {
            fixture.store().complete(tx, topic, node,
                List.of(StoreFixture.completion(withoutFlag, Resolution.Finished.of(Outcome.SUCCEEDED, null))), true);
            return null;
        });

        fixture.push(topic, "entity");
        ClaimedTask second = fixture.inTransaction(tx -> fixture.store()
            .claim(tx, ClaimRequest.of(topic, node, Ordering.SINGULAR_BY_IDENTIFIER, 10).withIncludePreviousOutput(true)).tasks()).getFirst();
        assertThat(second.previousOutput()).isEqualTo("v1");
        // Filtered does not overwrite "v1".
        fixture.inTransaction(tx -> {
            fixture.store().complete(tx, topic, node,
                List.of(StoreFixture.completion(second, StoreFixture.filtered("skip"))), true);
            return null;
        });

        // Two tasks for the same identifier completed in one FIFO batch record the latest (highest task_id) output.
        long thirdId = fixture.push(topic, "entity");
        long fourthId = fixture.push(topic, "entity");
        List<ClaimedTask> batch = fixture.inTransaction(tx -> fixture.store()
            .claim(tx, ClaimRequest.of(topic, node, Ordering.FIFO, 10).withIncludePreviousOutput(true)).tasks());
        assertThat(batch).extracting(ClaimedTask::previousOutput).containsOnly("v1");
        List<TaskStore.Completion> completions = new CopyOnWriteArrayList<>();
        for (ClaimedTask each : batch) {
            String output = each.id() == thirdId ? "v2" : "v3";
            completions.add(StoreFixture.completion(each, Resolution.Finished.of(Outcome.SUCCEEDED, output)));
        }
        assertThat(fourthId).isGreaterThan(thirdId);
        fixture.inTransaction(tx -> {
            fixture.store().complete(tx, topic, node, completions, true);
            return null;
        });

        fixture.push(topic, "entity");
        ClaimedTask fifth = fixture.inTransaction(tx -> fixture.store()
            .claim(tx, ClaimRequest.of(topic, node, Ordering.SINGULAR_BY_IDENTIFIER, 10).withIncludePreviousOutput(true)).tasks()).getFirst();
        assertThat(fifth.previousOutput()).isEqualTo("v3");
        fixture.complete(topic, node, fifth, StoreFixture.succeeded());

        // Completing with keepLastOutput = false does not record state for another identifier.
        fixture.push(topic, "unkept");
        ClaimedTask unkeptFirst = fixture.claim(topic, node).getFirst();
        fixture.inTransaction(tx -> {
            fixture.store().complete(tx, topic, node,
                List.of(StoreFixture.completion(unkeptFirst, Resolution.Finished.of(Outcome.SUCCEEDED, "ignored"))), false);
            return null;
        });
        fixture.push(topic, "unkept");
        ClaimedTask unkeptSecond = fixture.inTransaction(tx -> fixture.store()
            .claim(tx, ClaimRequest.of(topic, node, Ordering.FIFO, 10).withIncludePreviousOutput(true)).tasks()).getFirst();
        assertThat(unkeptSecond.previousOutput()).isNull();
        fixture.complete(topic, node, unkeptSecond, StoreFixture.succeeded());
    }

    @Test
    void deleting_a_topic_removes_its_identifier_state() throws SQLException {
        StoreFixture fixture = setUp();
        int retired = fixture.topic("retired");
        fixture.push(retired, "e1");
        ClaimedTask claimed = fixture.claim(retired, node).getFirst();
        fixture.inTransaction(tx -> {
            fixture.store().complete(tx, retired, node,
                List.of(StoreFixture.completion(claimed, Resolution.Finished.of(Outcome.SUCCEEDED, "saved"))), true);
            return null;
        });
        fixture.inTransaction(tx -> fixture.store().purgeAll(tx, retired, 100));
        boolean deleted = fixture.inTransaction(tx -> fixture.store().deleteTopic(tx, retired));
        assertThat(deleted).isTrue();

        // Recreating a topic with the same name starts with clean identifier state.
        int recreated = fixture.topic("retired");
        fixture.push(recreated, "e1");
        ClaimedTask fresh = fixture.inTransaction(tx -> fixture.store()
            .claim(tx, ClaimRequest.of(recreated, node, Ordering.FIFO, 10).withIncludePreviousOutput(true)).tasks()).getFirst();
        assertThat(fresh.previousOutput()).isNull();
    }
}
