package io.github.khopland.pgtasks.test.tck;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.EnumSet;
import java.util.List;
import java.util.Objects;

import io.github.khopland.pgtasks.Ordering;
import io.github.khopland.pgtasks.Outcome;
import io.github.khopland.pgtasks.admin.QueueState;
import io.github.khopland.pgtasks.admin.TaskProgress;
import io.github.khopland.pgtasks.admin.TaskQuery;
import io.github.khopland.pgtasks.admin.TaskView;
import io.github.khopland.pgtasks.spi.TaskStore.ClaimedTask;
import io.github.khopland.pgtasks.spi.TaskStore.ProgressReport;
import io.github.khopland.pgtasks.spi.TaskStore.Resolution;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** TCK: a running task's progress, and an operator's request that it stop. */
public abstract class RunningTaskTck extends StoreTck {

    private int topic, node;

    private StoreFixture setUp() throws SQLException {
        StoreFixture fixture = fixture();
        topic = fixture.topic("topic");
        node = fixture.node("node-a");
        return fixture;
    }

    private int record(StoreFixture fixture, int node, ProgressReport... reports) throws SQLException {
        return fixture.inTransaction(transaction -> fixture.store().recordProgress(transaction, node, List.of(reports)));
    }

    private List<Long> requestCancel(StoreFixture fixture, TaskQuery query) throws SQLException {
        return fixture.inTransaction(transaction -> fixture.store().requestCancel(transaction, topic, query, 100));
    }

    private List<Long> cancelRequests(StoreFixture fixture, int node) throws SQLException {
        return fixture.inTransaction(transaction -> fixture.store().cancelRequests(transaction, node));
    }

    private TaskView view(StoreFixture fixture, long id) throws SQLException {
        return fixture.view(id).orElseThrow();
    }

    @Test
    void progress_is_recorded_for_a_running_task_and_replaced_by_the_next_report() throws Exception {
        StoreFixture fixture = setUp();
        long id = fixture.push(topic, "a");
        ClaimedTask claimed = fixture.claim(topic, node).getFirst();

        assertThat(record(fixture, node, new ProgressReport(id, claimed.claim(), 0.4, "page 12/30"))).isEqualTo(1);
        TaskProgress first = Objects.requireNonNull(view(fixture, id).progress());
        assertThat(first.fraction()).isEqualTo(0.4);
        assertThat(first.message()).isEqualTo("page 12/30");
        assertThat(first.reportedAt()).isNotNull();

        fixture.advance(Duration.ofSeconds(5));
        assertThat(record(fixture, node, new ProgressReport(id, claimed.claim(), null, "almost there"))).isEqualTo(1);
        TaskProgress second = Objects.requireNonNull(view(fixture, id).progress());
        assertThat(second.fraction()).isNull();
        assertThat(second.message()).isEqualTo("almost there");
        assertThat(second.reportedAt()).isAfter(first.reportedAt());
        assertThat(view(fixture, id).state()).as("nothing else of the task changes").isEqualTo("active");
        assertThat(view(fixture, id).attempt()).isEqualTo(1);
    }

    @Test
    void progress_is_fenced_by_node_and_claim_number() throws SQLException {
        StoreFixture fixture = setUp();
        long id = fixture.push(topic, "a");
        long waiting = fixture.push(topic, "b");
        ClaimedTask claimed = fixture.claim(topic, node, Ordering.FIFO, 1).getFirst();
        int other = fixture.node("node-b");

        assertThat(record(fixture, other, new ProgressReport(id, claimed.claim(), 0.5, null))).as("another node").isZero();
        assertThat(record(fixture, node, new ProgressReport(id, claimed.claim() + 1, 0.5, null))).as("another claim").isZero();
        assertThat(record(fixture, node, new ProgressReport(waiting, 1, 0.5, null))).as("a task not running").isZero();
        assertThat(view(fixture, id).progress()).isNull();
        assertThat(view(fixture, waiting).progress()).isNull();
    }

    @Test
    void reports_for_several_tasks_go_in_one_call_and_skip_those_that_no_longer_match() throws SQLException {
        StoreFixture fixture = setUp();
        long a = fixture.push(topic, "a");
        long b = fixture.push(topic, "b");
        List<ClaimedTask> claimed = fixture.claim(topic, node);
        fixture.complete(topic, node, claimed.get(1), StoreFixture.succeeded());

        assertThat(record(fixture, node, new ProgressReport(a, claimed.get(0).claim(), 1.0, "done"),
            new ProgressReport(b, claimed.get(1).claim(), 0.5, null))).isEqualTo(1);
        assertThat(view(fixture, a).progress()).isNotNull();
        assertThat(view(fixture, b).progress()).as("finished").isNull();
    }

    @Test
    void a_task_that_stops_running_shows_no_progress_and_a_new_claim_starts_without_it() throws Exception {
        StoreFixture fixture = setUp();
        long id = fixture.push(topic, "a");
        ClaimedTask first = fixture.claim(topic, node).getFirst();
        record(fixture, node, new ProgressReport(id, first.claim(), 0.9, "nearly"));

        fixture.complete(topic, node, first, StoreFixture.retrying(Duration.ofSeconds(1)));
        assertThat(view(fixture, id).state()).isEqualTo("retrying");
        assertThat(view(fixture, id).progress()).isNull();

        fixture.advance(Duration.ofSeconds(2));
        fixture.promoteDue();
        ClaimedTask second = fixture.claim(topic, node).getFirst();
        assertThat(second.id()).isEqualTo(id);
        assertThat(view(fixture, id).progress()).isNull();

        fixture.complete(topic, node, second, StoreFixture.succeeded());
        assertThat(view(fixture, id).progress()).isNull();
    }

    @Test
    void a_report_of_more_than_the_whole_is_refused() {
        assertThatThrownBy(() -> new ProgressReport(1, 1, 1.5, null)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ProgressReport(1, 1, Double.NaN, null)).isInstanceOf(IllegalArgumentException.class);
        assertThat(new ProgressReport(1, 1, null, "x".repeat(2_000)).message()).hasSize(TaskProgress.MAX_MESSAGE);
    }

    @Test
    void a_request_to_stop_takes_only_running_tasks_and_keeps_when_it_was_first_made() throws Exception {
        StoreFixture fixture = setUp();
        long running = fixture.push(topic, "a");
        long ready = fixture.push(topic, "b");
        fixture.claim(topic, node, Ordering.FIFO, 1);

        assertThat(requestCancel(fixture, TaskQuery.ALL)).containsExactly(running);
        Instant asked = view(fixture, running).cancelRequestedAt();
        assertThat(asked).isNotNull();
        assertThat(view(fixture, ready).cancelRequestedAt()).isNull();
        assertThat(view(fixture, running).state()).as("nothing else changes").isEqualTo("active");

        fixture.advance(Duration.ofMinutes(1));
        assertThat(requestCancel(fixture, TaskQuery.ids(List.of(running, ready)))).as("asked again").containsExactly(running);
        assertThat(view(fixture, running).cancelRequestedAt()).isEqualTo(asked);
    }

    @Test
    void a_request_to_stop_follows_the_query() throws SQLException {
        StoreFixture fixture = setUp();
        long a = fixture.push(topic, "a");
        long b = fixture.push(topic, "b");
        fixture.claim(topic, node);

        assertThat(requestCancel(fixture, TaskQuery.ALL.withIdentifier("b"))).containsExactly(b);
        assertThat(requestCancel(fixture, TaskQuery.ids(List.of(a)))).containsExactly(a);
        assertThat(requestCancel(fixture, TaskQuery.ALL.inStates(EnumSet.of(QueueState.READY))))
            .as("only running tasks, whatever states the query names").isEmpty();
    }

    @Test
    void each_node_finds_the_requests_against_its_own_running_tasks() throws SQLException {
        StoreFixture fixture = setUp();
        int other = fixture.node("node-b");
        long a = fixture.push(topic, "a");
        long b = fixture.push(topic, "b");
        long c = fixture.push(topic, "c");
        fixture.claim(topic, node, Ordering.FIFO, 2);
        fixture.claim(topic, other, Ordering.FIFO, 1);
        assertThat(cancelRequests(fixture, node)).isEmpty();

        requestCancel(fixture, TaskQuery.ids(List.of(b, c)));

        assertThat(cancelRequests(fixture, node)).containsExactly(b);
        assertThat(cancelRequests(fixture, other)).containsExactly(c);
        assertThat(view(fixture, a).cancelRequestedAt()).isNull();
    }

    @Test
    void a_completion_finishes_a_task_as_cancelled_with_its_reason() throws SQLException {
        StoreFixture fixture = setUp();
        long id = fixture.push(topic, "a");
        ClaimedTask claimed = fixture.claim(topic, node).getFirst();
        requestCancel(fixture, TaskQuery.ALL);

        fixture.complete(topic, node, claimed, Resolution.Finished.of(Outcome.CANCELLED, "Cancelled by an operator while it ran"));

        TaskView view = view(fixture, id);
        assertThat(view.state()).isEqualTo("cancelled");
        assertThat(view.finished()).isTrue();
        assertThat(view.outcome()).isEqualTo(Outcome.CANCELLED);
        assertThat(view.output()).isEqualTo("Cancelled by an operator while it ran");
        assertThat(view.attempt()).isEqualTo(1);
        assertThat(view.progress()).isNull();
        assertThat(fixture.counts(topic).total()).isZero();
        assertThat(cancelRequests(fixture, node)).isEmpty();
    }

    @Test
    void a_cancelled_completion_without_history_leaves_nothing() throws SQLException {
        StoreFixture fixture = setUp();
        long id = fixture.push(topic, "a");
        ClaimedTask claimed = fixture.claim(topic, node).getFirst();

        fixture.complete(topic, node, claimed, Resolution.Finished.of(Outcome.CANCELLED, null).withoutHistory());

        assertThat(fixture.view(id)).isEmpty();
    }

    @Test
    void a_claim_says_whether_an_earlier_run_was_asked_to_stop() throws Exception {
        StoreFixture fixture = setUp();
        long asked = fixture.push(topic, "a");
        long left = fixture.push(topic, "b");
        List<ClaimedTask> first = fixture.claim(topic, node);
        assertThat(first).allSatisfy(claim -> assertThat(claim.cancelRequested()).isFalse());
        requestCancel(fixture, TaskQuery.ids(List.of(asked)));

        // The run ended without finishing either task: the request stays with the task.
        for (ClaimedTask claim : first) {
            fixture.complete(topic, node, claim, StoreFixture.retrying(Duration.ofSeconds(1)));
        }
        assertThat(view(fixture, asked).cancelRequestedAt()).isNotNull();
        fixture.advance(Duration.ofSeconds(2));
        fixture.promoteDue();

        List<ClaimedTask> second = fixture.claim(topic, node);
        assertThat(second).extracting(ClaimedTask::id).containsExactly(asked, left);
        assertThat(second.get(0).cancelRequested()).isTrue();
        assertThat(second.get(1).cancelRequested()).isFalse();
    }

    @Test
    void a_request_outlives_the_node_that_ran_the_task() throws Exception {
        StoreFixture fixture = setUp();
        long id = fixture.push(topic, "a");
        int crashed = fixture.node("crashed");
        fixture.claim(topic, crashed);
        requestCancel(fixture, TaskQuery.ALL);

        fixture.advance(Duration.ofHours(1));
        fixture.heartbeat(node);
        fixture.requeueExpired(node, Duration.ofMinutes(10));
        fixture.advance(Duration.ofHours(1));
        fixture.promoteDue();

        ClaimedTask claimed = fixture.claim(topic, node).getFirst();
        assertThat(claimed.id()).isEqualTo(id);
        assertThat(claimed.cancelRequested()).isTrue();
        assertThat(cancelRequests(fixture, node)).containsExactly(id);
    }

    @Test
    void reviving_a_dead_letter_drops_its_request() throws SQLException {
        StoreFixture fixture = setUp();
        long id = fixture.push(topic, "a");
        ClaimedTask claimed = fixture.claim(topic, node).getFirst();
        requestCancel(fixture, TaskQuery.ALL);
        fixture.complete(topic, node, claimed, StoreFixture.deadLetter());

        List<Long> revived = fixture.inTransaction(transaction -> fixture.store().revive(transaction, topic, TaskQuery.ALL, 10));
        assertThat(revived).containsExactly(id);

        assertThat(view(fixture, id).cancelRequestedAt()).isNull();
        assertThat(fixture.claim(topic, node).getFirst().cancelRequested()).isFalse();
    }
}
