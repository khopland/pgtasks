package io.github.khopland.pgtasks.test.tck;

import java.sql.SQLException;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.Ordering;
import io.github.khopland.pgtasks.spi.StoreTransaction;
import io.github.khopland.pgtasks.spi.TaskStore;
import io.github.khopland.pgtasks.spi.TaskStore.ClaimedTask;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import static io.github.khopland.pgtasks.test.tck.StoreFixture.ids;
import static io.github.khopland.pgtasks.test.tck.StoreFixture.prioritized;
import static io.github.khopland.pgtasks.test.tck.StoreFixture.task;
import static org.assertj.core.api.Assertions.assertThat;

/** TCK: the per-identifier ordering contract from plan section 10, cell by cell. */
public abstract class PollOrderingTck extends StoreTck {

    private int topic, node;

    private StoreFixture setUp() throws SQLException {
        StoreFixture fixture = fixture();
        topic = fixture.topic("topic");
        node = fixture.node("node-a");
        return fixture;
    }

    /** Puts one task for identifier "x" into the given state and returns its id. */
    private long earlier(StoreFixture fixture, String state) throws Exception {
        long id = fixture.push(topic, "x");
        switch (state) {
            case "ready" -> { }
            case "active" -> fixture.claim(topic, node);
            case "backing off" -> fixture.complete(topic, node, fixture.claim(topic, node).getFirst(), StoreFixture.retrying(Duration.ofHours(1)));
            case "retrying uncounted" -> fixture.complete(topic, node, fixture.claim(topic, node).getFirst(), StoreFixture.uncountedRetry(Duration.ofHours(1)));
            case "expired" -> {
                int crashed = fixture.node("crashed");
                fixture.claim(topic, crashed);
                fixture.advance(Duration.ofHours(1));
                fixture.heartbeat(node);
                assertThat(fixture.requeueExpired(node, Duration.ofMinutes(10))).containsExactly(topic);
            }
            case "suspended" -> fixture.complete(topic, node, fixture.claim(topic, node).getFirst(), StoreFixture.suspension());
            case "delayed" -> fixture.complete(topic, node, fixture.claim(topic, node).getFirst(), StoreFixture.later(Duration.ofHours(1)));
            case "dead-lettered" -> fixture.complete(topic, node, fixture.claim(topic, node).getFirst(), StoreFixture.deadLetter());
            case "finished" -> fixture.complete(topic, node, fixture.claim(topic, node).getFirst(), StoreFixture.succeeded());
            default -> throw new IllegalArgumentException(state);
        }
        return id;
    }

    static Stream<Arguments> table() {
        // earlier task is..., SINGULAR, ON_FAILURE, UNTIL_SUCCESS (true = the later task runs)
        return Stream.of(
            Arguments.of("ready", false, false, false),
            Arguments.of("active", false, false, false),
            Arguments.of("backing off", false, false, false),
            Arguments.of("retrying uncounted", false, false, false),
            Arguments.of("expired", false, false, false),
            Arguments.of("suspended", true, true, false),
            Arguments.of("delayed", true, true, false),
            Arguments.of("dead-lettered", true, false, false),
            Arguments.of("finished", true, true, true)
        ).flatMap(row -> {
            @Nullable Object[] values = row.get();
            return Stream.of(
                Arguments.of(values[0], Ordering.FIFO, true),
                Arguments.of(values[0], Ordering.SINGULAR_BY_IDENTIFIER, values[1]),
                Arguments.of(values[0], Ordering.SINGULAR_BY_IDENTIFIER_ON_FAILURE, values[2]),
                Arguments.of(values[0], Ordering.SINGULAR_BY_IDENTIFIER_UNTIL_SUCCESS, values[3])
            );
        });
    }

    @ParameterizedTest(name = "earlier task {0}, {1}: later task runs = {2}")
    @MethodSource("table")
    void later_task_waits_or_runs_as_the_table_says(String state, Ordering ordering, boolean runs) throws Exception {
        StoreFixture fixture = setUp();
        long earlier = earlier(fixture, state);
        long later = fixture.push(topic, "x");

        List<Long> claimed = ids(fixture.claim(topic, node, ordering, 10));

        assertThat(claimed.contains(later)).as("later task claimed").isEqualTo(runs);
        if (state.equals("ready") || state.equals("expired")) {
            assertThat(claimed).as("the earlier task itself is ready").contains(earlier);
        }
    }

    @ParameterizedTest
    @EnumSource(value = Ordering.class, names = "SINGULAR.*", mode = EnumSource.Mode.MATCH_ALL)
    void only_tasks_in_the_same_topic_count(Ordering ordering) throws SQLException {
        StoreFixture fixture = setUp();
        int other = fixture.topic("other");
        fixture.push(other, "x");
        fixture.claim(other, node);
        fixture.push(other, "x");
        long mine = fixture.push(topic, "x");

        assertThat(ids(fixture.claim(topic, node, ordering, 10))).containsExactly(mine);
    }

    @ParameterizedTest
    @EnumSource(value = Ordering.class, names = "SINGULAR.*", mode = EnumSource.Mode.MATCH_ALL)
    void later_failed_tasks_do_not_hold_back_earlier_ones(Ordering ordering) throws SQLException {
        StoreFixture fixture = setUp();
        long first = StoreFixture.id(fixture.push(topic, Insertion.APPEND, prioritized("x", 0)).getFirst());
        fixture.push(topic, Insertion.APPEND, prioritized("x", 5));
        // FIFO by priority claims the later task first; it dead-letters.
        ClaimedTask later = fixture.claim(topic, node, Ordering.FIFO, 1).getFirst();
        fixture.complete(topic, node, later, StoreFixture.deadLetter());

        assertThat(ids(fixture.claim(topic, node, ordering, 10))).containsExactly(first);
    }

    @ParameterizedTest
    @EnumSource(value = Ordering.class, names = "SINGULAR.*", mode = EnumSource.Mode.MATCH_ALL)
    void an_active_task_blocks_its_identifier_in_both_directions(Ordering ordering) throws SQLException {
        StoreFixture fixture = setUp();
        long first = StoreFixture.id(fixture.push(topic, Insertion.APPEND, prioritized("x", 0)).getFirst());
        fixture.push(topic, Insertion.APPEND, prioritized("x", 5));
        // The later task is running, e.g. because the earlier one committed late.
        fixture.claim(topic, node, Ordering.FIFO, 1);

        assertThat(ids(fixture.claim(topic, node, ordering, 10))).doesNotContain(first);
    }

    @ParameterizedTest
    @EnumSource(value = Ordering.class, names = "SINGULAR.*", mode = EnumSource.Mode.MATCH_ALL)
    void one_task_per_identifier_per_batch(Ordering ordering) throws SQLException {
        StoreFixture fixture = setUp();
        fixture.push(topic, Insertion.APPEND, task("x"), task("y"), task("x"), task("y"), task("z"));

        assertThat(fixture.claim(topic, node, ordering, 10)).extracting(ClaimedTask::identifier).containsExactly("x", "y", "z");
    }

    @Test
    void fifo_by_priority_then_sequence_and_claims_count_attempts() throws SQLException {
        StoreFixture fixture = setUp();
        List<Long> pushed = fixture.push(topic, Insertion.APPEND, prioritized("low", 0), prioritized("high", 5), prioritized("low2", 0))
            .stream().map(p -> p.id()).toList();

        List<ClaimedTask> claimed = fixture.claim(topic, node, Ordering.FIFO, 2);

        assertThat(ids(claimed)).containsExactly(pushed.get(1), pushed.get(0));
        assertThat(claimed).extracting(ClaimedTask::attempt).containsOnly(1);
        assertThat(claimed.getFirst().identifier()).isEqualTo("high");
        assertThat(claimed.getFirst().claimedAt()).isNotNull();
        assertThat(fixture.view(pushed.get(1)).orElseThrow().nodeId()).isEqualTo(node);
    }

    @Test
    void a_claim_carries_payload_and_lineage() throws SQLException {
        StoreFixture fixture = setUp();
        fixture.push(topic, Insertion.APPEND, TaskStore.NewTask.builder("x").payload("body", "v2").reference("ref").flow(3L, 1L).headers(HEADERS).build());

        ClaimedTask claimed = fixture.claim(topic, node).getFirst();

        assertThat(claimed.payload()).isEqualTo("body");
        assertThat(claimed.payloadType()).isEqualTo("v2");
        assertThat(claimed.reference()).isEqualTo("ref");
        assertThat(claimed.parentId()).isEqualTo(3L);
        assertThat(claimed.rootId()).isEqualTo(1L);
        assertThat(claimed.createdAt()).isNotNull();
        assertThat(claimed.headers()).isEqualTo(HEADERS);
    }

    @Test
    void a_claim_carries_no_headers_when_none_were_pushed() throws SQLException {
        StoreFixture fixture = setUp();
        fixture.push(topic, Insertion.APPEND, StoreFixture.task("plain"));

        assertThat(fixture.claim(topic, node).getFirst().headers()).isEmpty();
    }

    /** Values that need escaping as JSON, and some that don't fit in one byte. */
    private static final Map<String, String> HEADERS = Map.of(
        "traceparent", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
        "tracestate", "congo=t61rcWkgMzE,rojo=00f067aa0ba902b7",
        "korrelasjonsid", "a\"b\\c/d\n\te\u0001 \u00e6\u00f8\u00e5 \ud83d\ude00",
        "empty", "");

    @Test
    void concurrent_claimers_never_share_a_task() throws Exception {
        StoreFixture fixture = setUp();
        fixture.push(topic, Insertion.APPEND, StoreFixture.many("t", 50));
        try (StoreTransaction first = fixture.store().begin(); StoreTransaction second = fixture.store().begin()) {
            List<ClaimedTask> a = fixture.store().claim(first, TaskStore.ClaimRequest.of(topic, node, Ordering.FIFO, 30)).tasks();
            List<ClaimedTask> b = fixture.store().claim(second, TaskStore.ClaimRequest.of(topic, node, Ordering.FIFO, 30)).tasks();
            first.commit();
            second.commit();

            Set<Long> overlap = new HashSet<>(ids(a));
            overlap.retainAll(ids(b));
            assertThat(overlap).isEmpty();
            assertThat(a.size() + b.size()).isEqualTo(50);
        }
    }

    @ParameterizedTest
    @EnumSource(value = Ordering.class, names = "SINGULAR.*", mode = EnumSource.Mode.MATCH_ALL)
    void concurrent_claimers_never_take_the_same_identifier(Ordering ordering) throws Exception {
        StoreFixture fixture = setUp();
        fixture.push(topic, Insertion.APPEND, task("x"), task("x"), task("y"), task("y"));
        List<ClaimedTask> a;
        CompletableFuture<List<ClaimedTask>> b;
        try (StoreTransaction first = fixture.store().begin()) {
            a = fixture.store().claim(first, TaskStore.ClaimRequest.of(topic, node, ordering, 10)).tasks();
            b = claimElsewhere(fixture, ordering);
            Thread.sleep(300);      // let the other claim get as far as it can
            first.commit();
        }

        assertThat(a).extracting(ClaimedTask::identifier).containsExactly("x", "y");
        assertThat(b.get(10, TimeUnit.SECONDS)).isEmpty();
    }

    /**
     * Another node's claim isn't committed yet when an earlier task for its identifier turns
     * ready. A claim that starts then must not take the earlier task while the later one runs.
     */
    @ParameterizedTest
    @EnumSource(value = Ordering.class, names = {"SINGULAR_BY_IDENTIFIER", "SINGULAR_BY_IDENTIFIER_ON_FAILURE"})
    void a_claim_sees_a_concurrent_claim_when_an_earlier_task_is_promoted(Ordering ordering) throws Exception {
        StoreFixture fixture = setUp();
        long earlier = StoreFixture.id(fixture.push(topic, Insertion.APPEND, StoreFixture.delayed("x", Duration.ofMinutes(1))).getFirst());
        long later = fixture.push(topic, "x");
        fixture.advance(Duration.ofMinutes(2));
        List<ClaimedTask> a;
        CompletableFuture<List<ClaimedTask>> b;
        try (StoreTransaction first = fixture.store().begin()) {
            a = fixture.store().claim(first, TaskStore.ClaimRequest.of(topic, node, ordering, 10)).tasks();
            assertThat(fixture.promoteDue()).containsExactly(topic);
            b = claimElsewhere(fixture, ordering);
            Thread.sleep(300);
            first.commit();
        }

        assertThat(ids(a)).containsExactly(later);
        assertThat(b.get(10, TimeUnit.SECONDS)).as("the earlier task waits for the running one").isEmpty();
        assertThat(fixture.state(earlier)).isEqualTo("ready");
        assertThat(fixture.counts(topic).active()).isEqualTo(1);
    }

    /**
     * An earlier task's push commits after another node claimed a later task for the identifier,
     * but before that claim commits. A claim that starts then must not take the earlier task.
     */
    @ParameterizedTest
    @EnumSource(value = Ordering.class, names = "SINGULAR.*", mode = EnumSource.Mode.MATCH_ALL)
    void a_claim_sees_a_concurrent_claim_when_an_earlier_push_commits(Ordering ordering) throws Exception {
        StoreFixture fixture = setUp();
        List<ClaimedTask> a;
        CompletableFuture<List<ClaimedTask>> b;
        try (StoreTransaction push = fixture.store().begin()) {
            fixture.store().push(push, TaskStore.PushRequest.of(topic, Insertion.APPEND, List.of(task("x"))));
            fixture.push(topic, "x");
            try (StoreTransaction first = fixture.store().begin()) {
                a = fixture.store().claim(first, TaskStore.ClaimRequest.of(topic, node, ordering, 10)).tasks();
                push.commit();
                b = claimElsewhere(fixture, ordering);
                Thread.sleep(300);
                first.commit();
            }
        }

        assertThat(a).hasSize(1);
        assertThat(b.get(10, TimeUnit.SECONDS)).as("the other task for x waits for the running one").isEmpty();
        assertThat(fixture.counts(topic).active()).isEqualTo(1);
    }

    /** A claim in its own transaction on another thread, as another node's. */
    private CompletableFuture<List<ClaimedTask>> claimElsewhere(StoreFixture fixture, Ordering ordering) {
        int other;
        try {
            other = fixture.node("node-b");
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
        return CompletableFuture.supplyAsync(() -> {
            try {
                return fixture.claim(topic, other, ordering, 10);
            } catch (SQLException e) {
                throw new IllegalStateException(e);
            }
        });
    }
}
