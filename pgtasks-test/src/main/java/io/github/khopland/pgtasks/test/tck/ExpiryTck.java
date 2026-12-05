package io.github.khopland.pgtasks.test.tck;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;

import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.Ordering;
import io.github.khopland.pgtasks.Outcome;
import io.github.khopland.pgtasks.Retention;
import io.github.khopland.pgtasks.admin.TaskView;
import io.github.khopland.pgtasks.spi.TaskStore.ClaimedTask;
import io.github.khopland.pgtasks.spi.TaskStore.NewTask;
import io.github.khopland.pgtasks.spi.TaskStore.WaitingTask;
import io.github.khopland.pgtasks.spi.TaskStore.WaitingUpdate;
import io.github.khopland.pgtasks.spi.TaskStore.WakeUp;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** TCK: task deadlines, which expire work no node has claimed in time. */
public abstract class ExpiryTck extends StoreTck {

    private static final Duration TTL = Duration.ofMinutes(10);

    private int topic;
    private int node;

    private StoreFixture setUp() throws SQLException {
        StoreFixture fixture = fixture();
        topic = fixture.topic("topic");
        node = fixture.node("node-a");
        return fixture;
    }

    private static NewTask withTtl(String identifier) {
        return NewTask.builder(identifier).payload("payload-" + identifier, null).ttl(TTL).build();
    }

    private long push(StoreFixture fixture, NewTask task) throws SQLException {
        return StoreFixture.id(fixture.push(topic, Insertion.APPEND, task).getFirst());
    }

    private static List<TaskView> expire(StoreFixture fixture, int limit) throws SQLException {
        return fixture.inTransaction(transaction -> fixture.store().expireTasks(transaction, limit));
    }

    @Test
    void a_task_nobody_claimed_by_its_ttl_is_never_claimed_and_finishes_as_expired() throws Exception {
        StoreFixture fixture = setUp();
        long task = push(fixture, withTtl("late"));
        Instant pushed = fixture.store().clock().instant();

        TaskView waiting = fixture.view(task).orElseThrow();
        assertThat(waiting.expiresAt()).as("the deadline counts from the push")
            .isBetween(pushed.plus(TTL).minusSeconds(30), pushed.plus(TTL).plusSeconds(30));
        assertThat(expire(fixture, 100)).as("not yet due").isEmpty();

        fixture.advance(TTL.plusSeconds(1));
        assertThat(fixture.claim(topic, node)).as("past its deadline").isEmpty();

        List<TaskView> expired = expire(fixture, 100);
        assertThat(expired).extracting(TaskView::id).containsExactly(task);
        assertThat(expired.getFirst().outcome()).isEqualTo(Outcome.EXPIRED);
        assertThat(expired.getFirst().attempt()).as("no attempt taken").isZero();
        assertThat(expired.getFirst().payload()).isEqualTo("payload-late");

        TaskView finished = fixture.view(task).orElseThrow();
        assertThat(finished.finished()).isTrue();
        assertThat(finished.outcome()).isEqualTo(Outcome.EXPIRED);
        assertThat(fixture.counts(topic).ready()).isZero();
        assertThat(expire(fixture, 100)).as("swept once").isEmpty();
    }

    @Test
    void an_absolute_deadline_is_kept_and_one_already_past_expires_the_task_before_it_runs() throws Exception {
        StoreFixture fixture = setUp();
        Instant later = fixture.store().clock().instant().plus(Duration.ofHours(1)).truncatedTo(ChronoUnit.SECONDS);
        long future = push(fixture, NewTask.builder("future").expiresAt(later).build());
        long past = push(fixture, NewTask.builder("past").expiresAt(fixture.store().clock().instant().minusSeconds(60)).build());

        assertThat(fixture.view(future).orElseThrow().expiresAt()).isEqualTo(later);
        List<ClaimedTask> claimed = fixture.claim(topic, node);
        assertThat(StoreFixture.ids(claimed)).containsExactly(future);
        assertThat(claimed.getFirst().expiresAt()).as("the handler sees the deadline it had").isEqualTo(later);
        assertThat(expire(fixture, 100)).extracting(TaskView::id).containsExactly(past);
    }

    @Test
    void a_claimed_task_has_no_deadline_any_more_so_retries_and_dead_letters_never_expire() throws Exception {
        StoreFixture fixture = setUp();
        long retried = push(fixture, withTtl("retried"));
        long dead = push(fixture, withTtl("dead"));
        long running = push(fixture, withTtl("running"));
        List<ClaimedTask> claimed = fixture.claim(topic, node);
        assertThat(claimed).allSatisfy(task -> assertThat(task.expiresAt()).isNotNull());
        fixture.complete(topic, node, byId(claimed, retried), StoreFixture.retrying(Duration.ofMinutes(1)));
        fixture.complete(topic, node, byId(claimed, dead), StoreFixture.deadLetter());

        fixture.advance(TTL.plusMinutes(1));
        assertThat(expire(fixture, 100)).isEmpty();
        assertThat(fixture.view(running).orElseThrow().expiresAt()).isNull();
        assertThat(fixture.state(dead)).isEqualTo("dead_letter");

        assertThat(fixture.promoteDue()).containsExactly(topic);
        List<ClaimedTask> again = fixture.claim(topic, node);
        assertThat(StoreFixture.ids(again)).containsExactly(retried);
        assertThat(again.getFirst().expiresAt()).as("cleared by the first claim").isNull();
    }

    @Test
    void delayed_and_suspended_tasks_expire_too_and_a_late_one_is_never_promoted() throws Exception {
        StoreFixture fixture = setUp();
        long delayed = push(fixture, NewTask.builder("delayed").delay(Duration.ofHours(1)).ttl(TTL).build());
        long suspended = push(fixture, NewTask.builder("suspended").suspended(true).ttl(TTL).build());

        fixture.advance(Duration.ofHours(2));
        assertThat(fixture.promoteDue()).as("its run time came after its deadline").isEmpty();
        assertThat(fixture.state(delayed)).isEqualTo("scheduled");

        assertThat(expire(fixture, 100)).extracting(TaskView::id).containsExactlyInAnyOrder(delayed, suspended);
        assertThat(fixture.state(delayed)).isEqualTo("expired");
        assertThat(fixture.state(suspended)).isEqualTo("expired");
    }

    @Test
    void the_earliest_deadlines_expire_first_up_to_the_limit() throws Exception {
        StoreFixture fixture = setUp();
        long late = push(fixture, NewTask.builder("late").ttl(Duration.ofMinutes(3)).build());
        long early = push(fixture, NewTask.builder("early").ttl(Duration.ofMinutes(1)).build());
        long middle = push(fixture, NewTask.builder("middle").ttl(Duration.ofMinutes(2)).build());
        push(fixture, StoreFixture.task("none"));
        fixture.advance(Duration.ofMinutes(5));

        assertThat(expire(fixture, 2)).extracting(TaskView::id).containsExactly(early, middle);
        assertThat(expire(fixture, 2)).extracting(TaskView::id).containsExactly(late);
        assertThat(expire(fixture, 2)).isEmpty();
        assertThat(fixture.claim(topic, node)).extracting(ClaimedTask::identifier).containsExactly("none");
    }

    @Test
    void an_expired_task_no_longer_holds_back_its_identifier_under_an_ordering() throws Exception {
        StoreFixture fixture = setUp();
        long expiring = push(fixture, withTtl("same"));
        long next = push(fixture, StoreFixture.task("same"));
        fixture.advance(TTL.plusSeconds(1));

        assertThat(StoreFixture.ids(fixture.claim(topic, node, Ordering.SINGULAR_BY_IDENTIFIER_UNTIL_SUCCESS, 10)))
            .as("the expired one won't run, so it holds nothing back").containsExactly(next);
        assertThat(expire(fixture, 10)).extracting(TaskView::id).containsExactly(expiring);
    }

    @Test
    void a_topic_that_keeps_no_expired_history_drops_them() throws Exception {
        StoreFixture fixture = setUp();
        fixture.inTransaction(transaction -> {
            fixture.store().setRetention(transaction, topic, Map.of(Outcome.EXPIRED, Retention.none()));
            return null;
        });
        long task = push(fixture, withTtl("gone"));
        fixture.advance(TTL.plusSeconds(1));

        assertThat(expire(fixture, 10)).extracting(TaskView::id).containsExactly(task);
        assertThat(fixture.state(task)).isNull();
    }

    @Test
    void an_expired_task_is_not_coalesced_into_and_coalescing_sets_the_deadline_afresh() throws Exception {
        StoreFixture fixture = setUp();
        long stale = push(fixture, withTtl("stale"));
        long waiting = push(fixture, StoreFixture.task("waiting"));
        fixture.advance(TTL.plusSeconds(1));

        Instant before = fixture.store().clock().instant();
        Map<String, WaitingTask> found = fixture.inTransaction(transaction -> {
            fixture.store().lockIdentifiers(transaction, topic, List.of("stale", "waiting"));
            Map<String, WaitingTask> locked = fixture.store().lockWaiting(transaction, topic, List.of("stale", "waiting"));
            fixture.store().updateWaiting(transaction, topic,
                List.of(WaitingUpdate.of(waiting, withTtl("waiting"))), WakeUp.AT_COMMIT);
            return locked;
        });

        assertThat(found).as("past its deadline, so not waiting to run").containsOnlyKeys("waiting");
        assertThat(fixture.view(waiting).orElseThrow().expiresAt())
            .isBetween(before.plus(TTL).minusSeconds(30), before.plus(TTL).plusSeconds(30));
        assertThat(expire(fixture, 10)).extracting(TaskView::id).containsExactly(stale);
    }

    private static ClaimedTask byId(List<ClaimedTask> claimed, long id) {
        return claimed.stream().filter(task -> task.id() == id).findFirst().orElseThrow();
    }
}
