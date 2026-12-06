package io.github.khopland.pgtasks.test.tck;

import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.Ordering;
import io.github.khopland.pgtasks.admin.FinishedQuery;
import io.github.khopland.pgtasks.admin.TaskQuery;
import io.github.khopland.pgtasks.admin.TaskView;
import io.github.khopland.pgtasks.spi.TaskStore.Claim;
import io.github.khopland.pgtasks.spi.TaskStore.ClaimRequest;
import io.github.khopland.pgtasks.spi.TaskStore.ClaimedTask;
import io.github.khopland.pgtasks.spi.TaskStore.NewTask;
import io.github.khopland.pgtasks.spi.TaskStore.WaitingTask;
import io.github.khopland.pgtasks.spi.TaskStore.WaitingUpdate;
import io.github.khopland.pgtasks.spi.TaskStore.WakeUp;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

import static io.github.khopland.pgtasks.test.tck.StoreFixture.grouped;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * TCK: fairness groups. A claim takes round-robin across the groups that have ready tasks, so one
 * group's backlog never holds back the others, and caps how many of one group's tasks run at once.
 */
public abstract class FairnessTck extends StoreTck {

    private int topic;
    private int node;

    private StoreFixture setUp() throws SQLException {
        StoreFixture fixture = fixture();
        topic = fixture.topic("topic");
        node = fixture.node("node-a");
        return fixture;
    }

    private ClaimRequest request(int limit) {
        return ClaimRequest.of(topic, node, Ordering.FIFO, limit);
    }

    private void push(StoreFixture fixture, NewTask... tasks) throws SQLException {
        fixture.push(topic, Insertion.APPEND, tasks);
    }

    /** {@code count} tasks of one group, identified {@code <group>-0} on. */
    private static NewTask[] burst(@Nullable String group, int count) {
        String prefix = group == null ? "shared" : group;
        return IntStream.range(0, count).mapToObj(index -> grouped(prefix + "-" + index, group)).toArray(NewTask[]::new);
    }

    private static List<String> identifiers(List<ClaimedTask> tasks) {
        return tasks.stream().map(ClaimedTask::identifier).toList();
    }

    private static Map<String, Long> perGroup(List<ClaimedTask> tasks) {
        return tasks.stream().collect(Collectors.groupingBy(task -> Objects.requireNonNullElse(task.group(), "<none>"), Collectors.counting()));
    }

    private void succeed(StoreFixture fixture, ClaimedTask task) throws SQLException {
        fixture.complete(topic, node, task, StoreFixture.succeeded());
    }

    @Test
    void a_burst_in_one_group_does_not_hold_back_another() throws Exception {
        StoreFixture fixture = setUp();
        push(fixture, burst("noisy", 50));
        push(fixture, burst("quiet", 2));

        Claim claim = fixture.claim(request(10));

        assertThat(identifiers(claim.tasks())).as("in rounds: each group's first, then each group's second, then the rest")
            .containsExactly("noisy-0", "quiet-0", "noisy-1", "quiet-1", "noisy-2", "noisy-3", "noisy-4");
        assertThat(claim.tasks()).extracting(ClaimedTask::group).containsOnly("noisy", "quiet");
        assertThat(claim.groupCursor()).isEqualTo("quiet");
        assertThat(claim.moreGroups()).isFalse();
    }

    @Test
    void the_quiet_group_is_served_at_once_however_far_back_it_pushed() throws Exception {
        StoreFixture fixture = setUp();
        push(fixture, burst("noisy", 300));
        push(fixture, grouped("late", "quiet"));

        List<ClaimedTask> claimed = fixture.claim(request(100)).tasks();

        assertThat(identifiers(claimed)).contains("late");
        assertThat(perGroup(claimed)).containsEntry("noisy", 50L).containsEntry("quiet", 1L);
    }

    @Test
    void priority_orders_tasks_within_a_group_and_within_a_round_but_never_lets_one_group_take_the_others_share() throws Exception {
        StoreFixture fixture = setUp();
        push(fixture, grouped("a-low", "a"), NewTask.builder("a-high").group("a").priority(5).build());
        push(fixture, NewTask.builder("b-urgent-1").group("b").priority(100).build(),
            NewTask.builder("b-urgent-2").group("b").priority(100).build(),
            NewTask.builder("b-urgent-3").group("b").priority(100).build());

        assertThat(identifiers(fixture.claim(request(4)).tasks()))
            .containsExactly("b-urgent-1", "a-high", "b-urgent-2", "a-low");
    }

    @Test
    void the_visit_starts_after_the_cursor_and_wraps_around_so_every_group_takes_its_turn() throws Exception {
        StoreFixture fixture = setUp();
        for (String group : List.of("a", "b", "c", "d", "e")) {
            push(fixture, burst(group, 3));
        }

        Claim first = fixture.claim(request(2));
        assertThat(perGroup(first.tasks())).containsOnlyKeys("a", "b");
        assertThat(first.groupCursor()).isEqualTo("b");
        assertThat(first.moreGroups()).isTrue();

        Claim second = fixture.claim(request(2).withGroupCursor(first.groupCursor()));
        assertThat(perGroup(second.tasks())).containsOnlyKeys("c", "d");

        Claim third = fixture.claim(request(2).withGroupCursor(second.groupCursor()));
        assertThat(perGroup(third.tasks())).as("wraps around after the last group").containsOnlyKeys("e", "a");
        assertThat(third.groupCursor()).isEqualTo("a");

        Claim all = fixture.claim(request(10).withGroupCursor("c"));
        assertThat(all.moreGroups()).as("visited every group, ending with the cursor's").isFalse();
        assertThat(all.groupCursor()).isEqualTo("c");
        assertThat(perGroup(all.tasks())).containsOnlyKeys("a", "b", "c", "d", "e");
    }

    @Test
    void a_cursor_whose_group_is_gone_or_never_was_still_starts_after_it() throws Exception {
        StoreFixture fixture = setUp();
        push(fixture, grouped("a-0", "a"), grouped("c-0", "c"), grouped("e-0", "e"));

        assertThat(identifiers(fixture.claim(request(1).withGroupCursor("b")).tasks())).containsExactly("c-0");
        assertThat(identifiers(fixture.claim(request(1).withGroupCursor("zzz")).tasks())).as("past the last: wraps").containsExactly("a-0");
        assertThat(identifiers(fixture.claim(request(1).withGroupCursor("e")).tasks())).as("only the cursor's own group is left")
            .containsExactly("e-0");
    }

    @Test
    void groups_are_visited_in_the_order_of_their_code_points() throws Exception {
        StoreFixture fixture = setUp();
        // U+FF5E sorts before U+1F600 by code point, but after it in UTF-16 code units.
        List<String> names = List.of("😀", "B", "～", "a", "é", "aa");
        for (String name : names) {
            push(fixture, grouped("task-" + name, name));
        }
        List<String> visited = new ArrayList<>();
        String cursor = null;
        for (int claim = 0; claim < names.size(); claim++) {
            Claim one = fixture.claim(request(1).withGroupCursor(cursor));
            cursor = one.groupCursor();
            visited.add(one.tasks().getFirst().group());
        }
        assertThat(visited).containsExactly("B", "a", "aa", "é", "～", "😀");
    }

    @Test
    void ungrouped_tasks_share_one_group_of_their_own_that_takes_part_in_every_claim() throws Exception {
        StoreFixture fixture = setUp();
        push(fixture, burst(null, 10));
        push(fixture, burst("a", 10));

        Claim claim = fixture.claim(request(4));
        assertThat(identifiers(claim.tasks())).containsExactlyInAnyOrder("shared-0", "shared-1", "a-0", "a-1");
        assertThat(claim.tasks()).filteredOn(task -> task.group() == null).hasSize(2);

        push(fixture, burst("b", 10));
        Claim next = fixture.claim(request(3).withGroupCursor(claim.groupCursor()));
        assertThat(perGroup(next.tasks())).as("the shared group and two others")
            .containsEntry("<none>", 1L).containsEntry("b", 1L).containsEntry("a", 1L);

        Claim one = fixture.claim(request(1));
        assertThat(one.groupCursor()).as("a claim of one still visits a group beside the shared one").isEqualTo("a");
        assertThat(identifiers(one.tasks())).as("and takes the older of the two heads").containsExactly("shared-3");
    }

    @Test
    void a_topic_without_grouped_tasks_claims_as_it_always_did() throws Exception {
        StoreFixture fixture = setUp();
        push(fixture, StoreFixture.prioritized("low", 0), StoreFixture.prioritized("high", 9), StoreFixture.task("next"));

        Claim claim = fixture.claim(request(10));
        assertThat(identifiers(claim.tasks())).containsExactly("high", "low", "next");
        assertThat(claim.groupCursor()).isNull();
        assertThat(claim.moreGroups()).isFalse();
        assertThat(claim.tasks()).extracting(ClaimedTask::group).containsOnlyNulls();
    }

    @Test
    void a_cap_holds_a_group_to_that_many_active_tasks_and_the_others_take_the_room() throws Exception {
        StoreFixture fixture = setUp();
        push(fixture, burst("big", 20));
        push(fixture, burst("small", 20));
        push(fixture, burst(null, 20));

        List<ClaimedTask> first = fixture.claim(request(100).withMaxActivePerGroup(3)).tasks();
        assertThat(perGroup(first)).containsEntry("big", 3L).containsEntry("small", 3L)
            .as("tasks without a group are never capped").containsEntry("<none>", 20L);

        assertThat(fixture.claim(request(100).withMaxActivePerGroup(3)).tasks()).as("both at their cap").isEmpty();

        succeed(fixture, first.stream().filter(task -> "big".equals(task.group())).findFirst().orElseThrow());
        assertThat(identifiers(fixture.claim(request(100).withMaxActivePerGroup(3)).tasks())).as("room for one")
            .containsExactly("big-3");

        assertThat(perGroup(fixture.claim(request(100).withMaxActivePerGroup(5)).tasks())).as("a larger cap from a later claim")
            .containsEntry("big", 2L).containsEntry("small", 2L);
    }

    @Test
    void a_group_at_its_cap_is_passed_over_and_the_visit_goes_on_to_the_next() throws Exception {
        StoreFixture fixture = setUp();
        push(fixture, burst("a", 5));
        push(fixture, burst("b", 5));
        assertThat(perGroup(fixture.claim(request(1).withMaxActivePerGroup(1)).tasks())).containsOnlyKeys("a");

        Claim next = fixture.claim(request(1).withMaxActivePerGroup(1));
        assertThat(perGroup(next.tasks())).as("a is full, so b").containsOnlyKeys("b");
        assertThat(next.groupCursor()).isEqualTo("b");
        assertThat(next.moreGroups()).isFalse();

        Claim full = fixture.claim(request(1).withMaxActivePerGroup(1).withGroupCursor("b"));
        assertThat(full.tasks()).isEmpty();
        assertThat(full.groupCursor()).as("visited both").isEqualTo("b");
        assertThat(full.moreGroups()).isFalse();
    }

    @Test
    void a_visit_stops_after_four_groups_per_task_and_says_there_are_more() throws Exception {
        StoreFixture fixture = setUp();
        for (int group = 0; group < 12; group++) {
            String name = "g%02d".formatted(group);
            push(fixture, burst(name, 2));
        }
        for (int group = 0; group < 9; group++) {
            fixture.claim(request(1).withMaxActivePerGroup(1).withGroupCursor(group == 0 ? null : "g%02d".formatted(group - 1)));
        }

        Claim stopped = fixture.claim(request(1).withMaxActivePerGroup(1));
        assertThat(stopped.tasks()).as("g00 to g03 are full: " + ClaimRequest.GROUP_VISITS_PER_TASK + " visits for one task").isEmpty();
        assertThat(stopped.groupCursor()).isEqualTo("g03");
        assertThat(stopped.moreGroups()).isTrue();

        Claim stoppedAgain = fixture.claim(request(1).withMaxActivePerGroup(1).withGroupCursor(stopped.groupCursor()));
        assertThat(stoppedAgain.tasks()).isEmpty();
        assertThat(stoppedAgain.groupCursor()).isEqualTo("g07");

        Claim found = fixture.claim(request(1).withMaxActivePerGroup(1).withGroupCursor(stoppedAgain.groupCursor()));
        assertThat(identifiers(found.tasks())).containsExactly("g09-0");
        assertThat(found.groupCursor()).isEqualTo("g09");
        assertThat(found.moreGroups()).isTrue();
    }

    @Test
    void within_a_group_the_ordering_still_holds_tasks_back_and_an_expired_task_is_skipped() throws Exception {
        StoreFixture fixture = setUp();
        push(fixture, grouped("same", "a"), grouped("same", "a"), grouped("other", "a"),
            NewTask.builder("late").group("b").ttl(Duration.ofMinutes(1)).build(), grouped("b-0", "b"));
        fixture.advance(Duration.ofMinutes(2));

        List<ClaimedTask> claimed = fixture.claim(ClaimRequest.of(topic, node, Ordering.SINGULAR_BY_IDENTIFIER, 10)).tasks();

        assertThat(identifiers(claimed)).containsExactlyInAnyOrder("same", "other", "b-0");
    }

    @Test
    void an_identifier_runs_once_at_a_time_across_groups_under_a_singular_ordering() throws Exception {
        StoreFixture fixture = setUp();
        push(fixture, grouped("shared-id", "a"), grouped("shared-id", "b"), grouped("b-own", "b"));

        assertThat(identifiers(fixture.claim(ClaimRequest.of(topic, node, Ordering.SINGULAR_BY_IDENTIFIER, 10)).tasks()))
            .containsExactlyInAnyOrder("shared-id", "b-own");
        assertThat(fixture.claim(ClaimRequest.of(topic, node, Ordering.SINGULAR_BY_IDENTIFIER, 10)).tasks()).isEmpty();
    }

    @Test
    void a_paused_topic_claims_no_grouped_task() throws Exception {
        StoreFixture fixture = setUp();
        push(fixture, burst("a", 3));
        fixture.inTransaction(transaction -> fixture.store().pauseTopic(transaction, topic));

        assertThat(fixture.claim(request(10)).tasks()).isEmpty();

        fixture.inTransaction(transaction -> fixture.store().resumeTopic(transaction, topic));
        assertThat(fixture.claim(request(10)).tasks()).hasSize(3);
    }

    @Test
    void the_group_is_kept_through_retries_and_history_and_operators_can_narrow_by_it() throws Exception {
        StoreFixture fixture = setUp();
        push(fixture, grouped("one", "tenant-1"), grouped("two", "tenant-2"), grouped("three", "tenant-1"));

        List<TaskView> waiting = fixture.inTransaction(transaction -> fixture.store().tasks(transaction, topic, TaskQuery.ALL.withGroup("tenant-1"), 10));
        assertThat(waiting).extracting(TaskView::identifier).containsExactly("one", "three");
        assertThat(waiting).extracting(TaskView::group).containsOnly("tenant-1");

        List<ClaimedTask> claimed = fixture.claim(request(10)).tasks();
        ClaimedTask one = claimed.stream().filter(task -> task.identifier().equals("one")).findFirst().orElseThrow();
        fixture.complete(topic, node, one, StoreFixture.retrying(Duration.ofSeconds(1)));
        fixture.advance(Duration.ofSeconds(2));
        fixture.promoteDue();
        ClaimedTask retried = fixture.claim(request(10)).tasks().getFirst();
        assertThat(retried.group()).as("a retry stays in its group").isEqualTo("tenant-1");
        succeed(fixture, retried);
        for (ClaimedTask task : claimed) {
            if (task.id() != one.id()) {
                succeed(fixture, task);
            }
        }

        TaskView finished = fixture.view(one.id()).orElseThrow();
        assertThat(finished.finished()).isTrue();
        assertThat(finished.group()).isEqualTo("tenant-1");
        List<TaskView> history = fixture.inTransaction(transaction -> fixture.store().finished(transaction, topic, FinishedQuery.ALL.withGroup("tenant-2"), 10));
        assertThat(history).extracting(TaskView::identifier).containsExactly("two");
    }

    @Test
    void cancelling_by_group_takes_only_that_groups_tasks() throws Exception {
        StoreFixture fixture = setUp();
        push(fixture, burst("noisy", 5));
        push(fixture, burst("quiet", 2));

        List<TaskView> cancelled = fixture.inTransaction(transaction ->
            fixture.store().cancelTasks(transaction, topic, TaskQuery.ALL.withGroup("noisy"), 100));

        assertThat(cancelled).hasSize(5).extracting(TaskView::group).containsOnly("noisy");
        assertThat(cancelled.getFirst().outcome()).isNotNull();
        assertThat(identifiers(fixture.claim(request(10)).tasks())).containsExactly("quiet-0", "quiet-1");
    }

    @Test
    void a_coalescing_push_moves_the_waiting_task_to_the_new_creations_group() throws Exception {
        StoreFixture fixture = setUp();
        push(fixture, grouped("entity", "old"));

        fixture.inTransaction(transaction -> {
            WaitingTask waiting = Objects.requireNonNull(fixture.store().lockWaiting(transaction, topic, List.of("entity")).get("entity"));
            return fixture.store().updateWaiting(transaction, topic, List.of(WaitingUpdate.of(waiting.id(), grouped("entity", "new"))),
                WakeUp.AT_COMMIT);
        });

        assertThat(fixture.claim(request(10)).tasks()).singleElement().extracting(ClaimedTask::group).isEqualTo("new");
    }

    @Test
    void a_redundant_task_keeps_its_group_in_history() throws Exception {
        StoreFixture fixture = setUp();
        long first = StoreFixture.id(fixture.push(topic, Insertion.SUPERSEDE, grouped("entity", "g1")).getFirst());
        fixture.push(topic, Insertion.SUPERSEDE, grouped("entity", "g2"));

        TaskView superseded = fixture.view(first).orElseThrow();
        assertThat(superseded.finished()).isTrue();
        assertThat(superseded.group()).isEqualTo("g1");
    }

    @Test
    void draining_a_grouped_topic_takes_every_task_once() throws Exception {
        StoreFixture fixture = setUp();
        for (int group = 0; group < 7; group++) {
            push(fixture, burst("g" + group, group * 3 + 1));
        }
        push(fixture, burst(null, 9));
        int total = IntStream.range(0, 7).map(group -> group * 3 + 1).sum() + 9;

        List<Long> seen = new ArrayList<>();
        String cursor = null;
        for (int claim = 0; claim < 1000 && seen.size() < total; claim++) {
            Claim batch = fixture.claim(request(10).withGroupCursor(cursor).withMaxActivePerGroup(4));
            cursor = batch.groupCursor() != null ? batch.groupCursor() : cursor;
            for (ClaimedTask task : batch.tasks()) {
                seen.add(task.id());
                succeed(fixture, task);
            }
        }
        assertThat(seen).hasSize(total).doesNotHaveDuplicates();
        assertThat(fixture.claim(request(10)).tasks()).isEmpty();
    }
}
