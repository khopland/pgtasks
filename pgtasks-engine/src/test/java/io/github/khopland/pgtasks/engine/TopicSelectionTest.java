package io.github.khopland.pgtasks.engine;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.pgtasks.Decision;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.admin.TopicStatus;
import io.github.khopland.pgtasks.memory.InMemoryTaskStore;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** One application deployed several times, each deployment processing its own share of the topics. */
class TopicSelectionTest {

    private static final TopicRef<String> FAST = TopicRef.of("fast", String.class);
    private static final TopicRef<String> HEAVY = TopicRef.of("heavy", String.class);
    private static final TopicRef<String> REPORTS_DAILY = TopicRef.of("reports.daily", String.class);
    private static final TopicRef<String> REPORTS_MONTHLY = TopicRef.of("reports.monthly", String.class);
    private static final TopicRef<String> ELSEWHERE = TopicRef.of("elsewhere", String.class);

    private final List<String> handled = new CopyOnWriteArrayList<>();

    /** The one application's topics, as every deployment of it registers them. */
    private TaskConfigurer application() {
        return tasks -> {
            for (TopicRef<String> topic : List.of(FAST, HEAVY, REPORTS_DAILY, REPORTS_MONTHLY)) {
                tasks.topic(topic, batch -> batch.decide(task -> {
                    handled.add(topic.name() + ":" + task.payload());
                    return Decision.success();
                }));
            }
            tasks.pushesTo(ELSEWHERE);
        };
    }

    private TaskEngineBuilder node(InMemoryTaskStore store, String name) {
        return TaskEngine.builder().store(store).node(name).configure("app", application());
    }

    @Test
    void an_excluded_topic_is_registered_and_pushable_but_not_processed_here() throws Exception {
        InMemoryTaskStore store = new InMemoryTaskStore();
        try (TaskEngine fast = node(store, "worker-fast").excludeTopics(HEAVY.name()).build().start()) {
            assertThat(fast.processing()).containsExactlyInAnyOrder(FAST.name(), REPORTS_DAILY.name(), REPORTS_MONTHLY.name());
            assertThat(fast.excludedTopics()).containsExactly(HEAVY.name());

            fast.tasks().independently().push(FAST, "a", "1");
            long heavy = fast.tasks().independently().push(HEAVY, "b", "2").id();
            TaskTester tester = TaskTester.of(fast);
            tester.awaitIdle();

            assertThat(handled).containsExactly("fast:1");
            assertThat(tester.counts(HEAVY).ready()).isEqualTo(1);
            assertThat(fast.admin().find(heavy).orElseThrow().state()).isEqualTo("ready");
            // The operator still sees the topic, as one this node doesn't process.
            assertThat(fast.admin().topic(HEAVY.name()).map(TopicStatus::processing)).contains(false);
            assertThat(fast.admin().topic(FAST.name()).map(TopicStatus::processing)).contains(true);
            // A backlog in a topic another deployment processes is no concern of this node's health.
            EngineHealth health = fast.health();
            assertThat(health.running()).isTrue();
            assertThat(health.heartbeatOnTime()).isTrue();
            assertThat(health.stuck()).isEmpty();
            assertThat(health.held()).isEmpty();
            // Housekeeping runs here as on any node.
            tester.awaitIdle();
            assertThat(fast.leadsHousekeeping()).isTrue();

            // The deployment that runs the heavy topic picks it up.
            try (TaskEngine heavyNode = node(store, "worker-heavy").includeTopics(HEAVY.name()).build().start()) {
                assertThat(heavyNode.processing()).containsExactly(HEAVY.name());
                TaskTester.of(fast, heavyNode).awaitIdle();
                assertThat(handled).containsExactly("fast:1", "heavy:2");
            }
        }
    }

    @Test
    void a_pattern_selects_topics_and_exclude_wins_over_include() throws Exception {
        InMemoryTaskStore store = new InMemoryTaskStore();
        try (TaskEngine reports = node(store, "reports").includeTopics("reports.*").build().start()) {
            assertThat(reports.processing()).containsExactlyInAnyOrder(REPORTS_DAILY.name(), REPORTS_MONTHLY.name());
            assertThat(reports.excludedTopics()).containsExactly(FAST.name(), HEAVY.name());
        }
        try (TaskEngine daily = node(store, "daily").includeTopics("reports.*").excludeTopics("*monthly").build().start()) {
            assertThat(daily.processing()).containsExactly(REPORTS_DAILY.name());
        }
        try (TaskEngine all = node(store, "all").build().start()) {
            assertThat(all.excludedTopics()).isEmpty();
            assertThat(all.processing()).hasSize(4);
        }
    }

    @Test
    void a_node_that_excludes_every_topic_runs_housekeeping_and_processes_nothing() throws Exception {
        InMemoryTaskStore store = new InMemoryTaskStore();
        try (TaskEngine api = node(store, "api").excludeTopics("*").build().start()) {
            api.tasks().independently().push(FAST, "a", "1");
            TaskTester.of(api).awaitIdle();
            assertThat(api.processing()).isEmpty();
            assertThat(api.leadsHousekeeping()).isTrue();
            assertThat(handled).isEmpty();
        }
    }

    @Test
    void names_that_match_no_registered_topic_fail_the_build() {
        InMemoryTaskStore store = new InMemoryTaskStore();
        assertThatThrownBy(() -> node(store, "n").includeTopics("fast", "heavvy").excludeTopics("billing.*").build())
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("includeTopics: 'heavvy' matches no topic this node registers with a handler")
            .hasMessageContaining("excludeTopics: 'billing.*' matches no topic")
            .hasMessageContaining("[fast, heavy, reports.daily, reports.monthly]");
        // A topic it only pushes to has no handler here to run.
        assertThatThrownBy(() -> node(store, "n").includeTopics(ELSEWHERE.name()).build())
            .hasMessageContaining("includeTopics: 'elsewhere' matches no topic");
        assertThatThrownBy(() -> node(store, "n").excludeTopics("Not A Topic").build())
            .hasMessageContaining("excludeTopics: 'Not A Topic' is neither a topic name nor a pattern");
    }

    @Test
    void an_excluded_topic_is_not_woken_here() throws Exception {
        InMemoryTaskStore store = new InMemoryTaskStore();
        try (TaskEngine fast = node(store, "fast").excludeTopics(HEAVY.name()).build().start()) {
            fast.wake(HEAVY.name());
            fast.tasks().independently().push(HEAVY, "b", "2");
            Thread.sleep(Duration.ofMillis(200));
            assertThat(handled).isEmpty();
            assertThat(Set.copyOf(fast.processing())).doesNotContain(HEAVY.name());
        }
    }
}
