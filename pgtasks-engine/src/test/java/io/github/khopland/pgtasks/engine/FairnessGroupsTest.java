package io.github.khopland.pgtasks.engine;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.Decision;
import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.Ordering;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.test.PostgresDatabase;
import io.github.khopland.pgtasks.test.PostgresExtension;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import static io.github.khopland.pgtasks.engine.EngineFixture.await;
import static org.assertj.core.api.Assertions.assertThat;

/** Groups end to end on real Postgres: fair claiming and per-group caps across several workers. */
class FairnessGroupsTest {

    @RegisterExtension
    static PostgresExtension postgres = EngineFixture.extension();

    private static final TopicRef<String> TENANTS = TopicRef.of("tenants", String.class);

    private EngineFixture fixture;

    @BeforeEach
    void setUp(PostgresDatabase database) {
        fixture = new EngineFixture(database);
    }

    @AfterEach
    void tearDown() {
        fixture.close();
    }

    private static Creation<String> task(int index, String group) {
        return Creation.of("item-" + index, group + "/" + index).withGroup(group);
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(value = Ordering.class, names = {"FIFO", "SINGULAR_BY_IDENTIFIER"})
    @DisplayName("No group ever runs more tasks at once than its cap, across nodes, and every task runs")
    void the_cap_holds_across_workers(Ordering ordering) throws Exception {
        Map<String, AtomicInteger> running = new ConcurrentHashMap<>();
        Map<String, AtomicInteger> highest = new ConcurrentHashMap<>();
        List<String> violations = new CopyOnWriteArrayList<>();
        Set<String> done = ConcurrentHashMap.newKeySet();
        Set<String> nodes = ConcurrentHashMap.newKeySet();
        fixture.createTopics(TENANTS.name());
        for (String node : List.of("node-a", "node-b", "node-c")) {
            fixture.create(node, List.of(Topic.of(TENANTS, batch -> batch.decide(task -> {
                String group = task.findGroup().orElseThrow();
                nodes.add(node);
                int now = running.computeIfAbsent(group, ignored -> new AtomicInteger()).incrementAndGet();
                highest.computeIfAbsent(group, ignored -> new AtomicInteger()).accumulateAndGet(now, Math::max);
                if (now > 2) {
                    violations.add(now + " tasks of " + group + " ran at once");
                }
                try {
                    Thread.sleep(3);
                    done.add(task.payload());
                    return Decision.success();
                } finally {
                    running.get(group).decrementAndGet();
                }
            })).with(TopicSettings.defaults().withOrdering(ordering).withConcurrency(3).withBatchSize(4).withMaxActivePerGroup(2))), settings -> settings);
        }
        // The whole backlog is queued before the first claim, so every node meets every group at once.
        // Ten groups capped at two is more than one node holds (3 batches of 4), so every node gets work.
        fixture.engines().getFirst().tasks().independently()
            .push(TENANTS, Insertion.APPEND, IntStream.range(0, 200).mapToObj(index -> task(index, "tenant-" + index % 10)).toList());
        for (TaskEngine engine : fixture.engines()) {
            engine.start();
        }

        fixture.awaitQueueEmpty(Duration.ofSeconds(60));

        assertThat(violations).isEmpty();
        assertThat(done).hasSize(200);
        assertThat(nodes).as("work was spread over several workers").hasSizeGreaterThan(1);
        assertThat(highest.values()).as("the cap is a cap, not a lock: some group ran two at once").anySatisfy(max -> assertThat(max.get()).isEqualTo(2));
    }

    @Test
    @DisplayName("A tenant with one task is served while another tenant's backlog is still large")
    void a_quiet_tenant_is_not_stuck_behind_a_burst() throws Exception {
        List<String> handled = new CopyOnWriteArrayList<>();
        AtomicInteger burstLeftWhenQuietRan = new AtomicInteger(-1);
        fixture.createTopics(TENANTS.name());
        TaskEngine engine = fixture.start("node-a", List.of(Topic.of(TENANTS, batch -> batch.decide(task -> {
            handled.add(task.payload());
            if (task.findGroup().orElseThrow().equals("quiet")) {
                burstLeftWhenQuietRan.set((int) fixture.count("SELECT count(*) FROM pgtasks.queue WHERE group_key = 'burst'"));
            }
            try {
                Thread.sleep(2);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return Decision.success();
        })).with(TopicSettings.defaults().withConcurrency(1).withBatchSize(10))));

        engine.tasks().independently().push(TENANTS, Insertion.APPEND, IntStream.range(0, 400).mapToObj(index -> task(index, "burst")).toList());
        await("the burst to start", Duration.ofSeconds(10), () -> !handled.isEmpty());
        engine.tasks().independently().push(TENANTS, Insertion.APPEND, task(0, "quiet"));

        fixture.awaitQueueEmpty(Duration.ofSeconds(60));
        assertThat(burstLeftWhenQuietRan.get()).as("burst tasks still queued when the quiet tenant's task ran").isGreaterThan(200);
        assertThat(handled).hasSize(401);
    }
}
