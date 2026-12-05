package io.github.khopland.pgtasks.engine;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.function.Predicate;

import io.github.khopland.pgtasks.BatchHandler;
import io.github.khopland.pgtasks.Decision;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.admin.TaskView;
import io.github.khopland.pgtasks.memory.InMemoryTaskStore;
import io.github.khopland.pgtasks.spi.ManualClock;
import io.github.khopland.pgtasks.test.PostgresDatabase;
import io.github.khopland.pgtasks.test.PostgresExtension;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A failure with a minimum delay, such as an upstream's Retry-After: a failure like any other,
 * recorded and classified by the topic's retry policy, that retries no sooner than asked.
 */
class FailureDelayTest {

    @RegisterExtension
    static PostgresExtension postgres = EngineFixture.extension();

    private static final TopicRef<String> WORK = TopicRef.of("work", String.class);

    /** What a client throws on a 429. */
    static final class Throttled extends RuntimeException {
        Throttled() {
            super("429 Too Many Requests");
        }
    }

    private final ManualClock clock = ManualClock.startingNow();
    private TaskEngine engine;
    private TaskTester tester;
    private EngineFixture fixture;

    @AfterEach
    void stop() {
        if (engine != null) {
            engine.close();
        }
        if (fixture != null) {
            fixture.close();
        }
    }

    private long start(Retry retry, BatchHandler<String> handler) throws Exception {
        engine = TaskEngine.builder()
            .store(new InMemoryTaskStore(clock))
            .configure("work", tasks -> tasks.topic(WORK, handler, topic -> topic.retry(retry)))
            .build()
            .start();
        tester = TaskTester.of(engine);
        long id = engine.tasks().independently().push(WORK, "a", "payload").id();
        tester.awaitIdle();
        return id;
    }

    private Duration untilRetry(TaskView view) {
        return Duration.between(clock.instant(), view.runAt());
    }

    @Test
    @DisplayName("A counted failure waits the longer delay, keeps its error and streak, and dead-letters when the attempts are used up")
    void a_counted_failure_waits_at_least_as_asked() throws Exception {
        long id = start(Retry.standard().attempts(3), batch -> batch.decide(task -> Decision.failed(new Throttled(), Duration.ofHours(1))));

        TaskView first = engine.admin().find(id).orElseThrow();
        assertThat(first.state()).isEqualTo("retrying");
        assertThat(first.attempt()).isEqualTo(1);
        assertThat(first.failures()).isEqualTo(1);
        assertThat(first.error()).contains("429 Too Many Requests");
        assertThat(untilRetry(first)).as("an hour, not the policy's 10 s").isEqualTo(Duration.ofHours(1));
        Instant firstFailedAt = first.firstFailedAt();
        assertThat(firstFailedAt).isNotNull();

        tester.advance(Duration.ofHours(1));
        tester.awaitIdle();
        TaskView second = engine.admin().find(id).orElseThrow();
        assertThat(second.failures()).as("unlike later(), the streak goes on").isEqualTo(2);
        assertThat(second.firstFailedAt()).isEqualTo(firstFailedAt);
        assertThat(second.attempt()).isEqualTo(2);

        tester.advance(Duration.ofHours(1));
        tester.awaitIdle();
        TaskView dead = engine.admin().find(id).orElseThrow();
        assertThat(dead.state()).as("no attempts left").isEqualTo("dead_letter");
        assertThat(dead.error()).contains("429 Too Many Requests");
    }

    @Test
    @DisplayName("An uncounted failure waits at least as asked without using up an attempt")
    void an_uncounted_failure_waits_at_least_as_asked() throws Exception {
        long id = start(Retry.standard().attempts(1).notCounting(Throttled.class),
            batch -> batch.decide(task -> Decision.failed(new Throttled(), Duration.ofMinutes(5))));

        for (int failure = 1; failure <= 3; failure++) {
            TaskView view = engine.admin().find(id).orElseThrow();
            assertThat(view.state()).isEqualTo("retrying");
            assertThat(view.failures()).isEqualTo(failure);
            assertThat(view.error()).contains("429");
            assertThat(untilRetry(view)).isEqualTo(Duration.ofMinutes(5));
            tester.advance(Duration.ofMinutes(5));
            tester.awaitIdle();
        }
    }

    @Test
    @DisplayName("The policy's backoff wins when it is the longer")
    void a_shorter_delay_than_the_backoff_changes_nothing() throws Exception {
        long id = start(Retry.standard().attempts(3), batch -> batch.decide(task -> Decision.failed("busy", Duration.ofMillis(1))));

        TaskView view = engine.admin().find(id).orElseThrow();
        assertThat(view.state()).isEqualTo("retrying");
        assertThat(untilRetry(view)).as("10 s, up to 20 % shorter").isBetween(Duration.ofSeconds(8), Duration.ofSeconds(10));
    }

    @Test
    @DisplayName("Under a time budget, a retry the delay would put past the budget dead-letters the task")
    void a_delay_past_the_budget_dead_letters() throws Exception {
        long id = start(Retry.standard().giveUpAfter(Duration.ofHours(1)),
            batch -> batch.decide(task -> Decision.failed(new Throttled(), Duration.ofHours(2))));
        assertThat(engine.admin().find(id).orElseThrow().state()).isEqualTo("dead_letter");
        engine.close();

        long within = start(Retry.standard().giveUpAfter(Duration.ofHours(1)),
            batch -> batch.decide(task -> Decision.failed(new Throttled(), Duration.ofMinutes(30))));
        TaskView view = engine.admin().find(within).orElseThrow();
        assertThat(view.state()).isEqualTo("retrying");
        assertThat(untilRetry(view)).isEqualTo(Duration.ofMinutes(30));
    }

    @Test
    @DisplayName("A classification test that throws doesn't lose the completion: the failure counts")
    void a_throwing_test_counts_the_failure() throws Exception {
        Predicate<Throwable> broken = e -> {
            throw new IllegalStateException("bug in the test");
        };
        long id = start(Retry.standard().attempts(3).deadLetterWhen(broken).notCountingWhen(broken),
            batch -> batch.decide(task -> Decision.failed(new Throttled(), Duration.ofMinutes(1))));

        TaskView view = engine.admin().find(id).orElseThrow();
        assertThat(view.state()).isEqualTo("retrying");
        assertThat(view.attempt()).isEqualTo(1);
        assertThat(untilRetry(view)).isEqualTo(Duration.ofMinutes(1));
    }

    @Test
    @DisplayName("Status codes on one exception type: 400 dead-letters, 429 retries uncounted after Retry-After")
    void tests_and_delays_together() throws Exception {
        Retry retry = Retry.standard().attempts(1)
            .deadLetterWhen(e -> e instanceof RetryTest.HttpFailure http && http.status == 400)
            .notCountingWhen(e -> e instanceof RetryTest.HttpFailure http && http.status == 429);
        long id = start(retry, batch -> batch.decide(task -> Decision.failed(new RetryTest.HttpFailure(429), Duration.ofSeconds(30))));
        TaskView throttled = engine.admin().find(id).orElseThrow();
        assertThat(throttled.state()).isEqualTo("retrying");
        assertThat(untilRetry(throttled)).isEqualTo(Duration.ofSeconds(30));
        engine.close();

        long bad = start(retry, batch -> batch.decide(task -> Decision.failed(new RetryTest.HttpFailure(400), Duration.ofSeconds(30))));
        assertThat(engine.admin().find(bad).orElseThrow().state()).isEqualTo("dead_letter");
    }

    @Test
    @DisplayName("On Postgres too: the retry is at least the delay away, with the error kept")
    void on_postgres(PostgresDatabase database) throws Exception {
        fixture = new EngineFixture(database);
        fixture.createTopics(WORK.name());
        Topic<String> topic = Topic.of(WORK, batch -> batch.decide(task -> Decision.failed(new Throttled(), Duration.ofHours(1))));
        topic = topic.with(topic.settings().withRetry(Retry.standard().notCounting(Throttled.class)));
        TaskEngine postgresEngine = fixture.start("node-a", List.of(topic));
        long id = postgresEngine.tasks().independently().push(WORK, "a", "payload").id();

        EngineFixture.await("the failure", Duration.ofSeconds(10),
            () -> postgresEngine.admin().find(id).map(view -> view.state().equals("retrying")).orElse(false));
        TaskView view = postgresEngine.admin().find(id).orElseThrow();
        assertThat(view.failures()).isEqualTo(1);
        assertThat(view.firstFailedAt()).isNotNull();
        assertThat(view.error()).contains("429 Too Many Requests");
        assertThat(Duration.between(Instant.now(), view.runAt())).isBetween(Duration.ofMinutes(59), Duration.ofMinutes(61));
    }
}
