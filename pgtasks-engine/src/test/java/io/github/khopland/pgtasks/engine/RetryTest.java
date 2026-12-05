package io.github.khopland.pgtasks.engine;

import java.net.ConnectException;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import java.util.random.RandomGenerator;

import io.github.khopland.pgtasks.Decision;
import io.github.khopland.pgtasks.memory.InMemoryTaskStore;

import org.junit.jupiter.api.Test;

import static io.github.khopland.pgtasks.engine.Retry.Kind.COUNTED;
import static io.github.khopland.pgtasks.engine.Retry.Kind.DEAD_LETTER;
import static io.github.khopland.pgtasks.engine.Retry.Kind.NOT_COUNTED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RetryTest {

    private static final RandomGenerator NO_JITTER = new RandomGenerator() {
        @Override
        public long nextLong() {
            return 0;
        }

        @Override
        public double nextDouble() {
            return 1;
        }
    };

    @Test
    void the_standard_policy_ramps_to_half_an_hour_and_gives_up_after_a_week() {
        Retry retry = Retry.standard();
        assertThat(retry.backoff(1, NO_JITTER)).isEqualTo(Duration.ofSeconds(10));
        assertThat(retry.backoff(8, NO_JITTER)).isEqualTo(Duration.ofSeconds(1280));
        assertThat(retry.backoff(9, NO_JITTER)).isEqualTo(Duration.ofMinutes(30));
        // 10 s + ... + 1,280 s = 2,550 s ramping, then (7 days - 2,550 s) / 30 min = 334 more.
        assertThat(retry.nominalAttempts()).isEqualTo(343);
        assertThat(retry.describe()).isEqualTo("for 7 days after the first failure (about 343 attempts), from PT10S x2.0 up to PT30M");
    }

    @Test
    void backoffs_and_budgets_of_centuries_are_computed_without_overflow() {
        Duration centuries = Duration.ofDays(365L * 500);
        Retry slow = Retry.exponential(Duration.ofDays(365L * 400), centuries);
        assertThat(slow.backoff(1, NO_JITTER)).isEqualTo(Duration.ofDays(365L * 400));
        assertThat(slow.backoff(2, NO_JITTER)).as("doubled, then capped").isEqualTo(centuries);
        assertThat(slow.forever().backoff(10, NO_JITTER)).isEqualTo(centuries);
        assertThat(slow.describe()).isEqualTo("for 7 days after the first failure (about 1 attempt), from PT3504000H x2.0 up to PT4380000H");
        assertThat(Retry.standard().giveUpAfter(Duration.ofDays(365L * 900)).nominalAttempts()).isGreaterThan(15_000_000);
    }

    @Test
    void a_budget_forever_or_a_number_of_attempts() {
        Retry ramp = Retry.exponential(Duration.ofSeconds(10), Duration.ofMinutes(30));
        assertThat(ramp.giveUpAfter(Duration.ofHours(1)).nominalAttempts()).as("2,550 s ramping, then 1,050 s left: no room for another").isEqualTo(9);
        assertThat(ramp.forever().isForever()).isTrue();
        assertThat(ramp.isForever()).as("a budget gives up").isFalse();
        assertThat(ramp.forever().allowsAnotherAfter(1_000_000, null, Instant.now(), Duration.ofMinutes(30))).isTrue();
        assertThat(ramp.forever().describe()).isEqualTo("forever, from PT10S x2.0 up to PT30M");
        assertThat(ramp.attempts(5).describe()).isEqualTo("5 attempts, from PT10S x2.0 up to PT30M");
        assertThat(Retry.none().allowsAnotherAfter(1, null, Instant.now(), Duration.ZERO)).isFalse();
        // A tiny backoff and a long budget: counted at once, not one by one.
        assertThat(Retry.exponential(Duration.ofMillis(1), Duration.ofMillis(1)).giveUpAfter(Duration.ofDays(1)).nominalAttempts())
            .isEqualTo(86_400_001);
        assertThat(Retry.exponential(Duration.ofMillis(1), Duration.ofMillis(1)).giveUpAfter(Duration.ofDays(365)).nominalAttempts())
            .as("capped below forever").isEqualTo(Retry.FOREVER - 1);
        assertThatThrownBy(() -> Retry.none().giveUpAfter(Duration.ofDays(1))).hasMessageContaining("backoff above zero");
    }

    /** Review 2026-11-21: the budget was an attempt count, so jitter gave up early and uncounted waits stretched it. */
    @Test
    void a_budget_is_time_since_the_first_failure() {
        Retry week = Retry.standard();
        Instant now = Instant.parse("2026-11-21T12:00:00Z");
        Duration halfHour = Duration.ofMinutes(30);
        assertThat(week.allowsAnotherAfter(400, now.minus(Duration.ofDays(6)), now, halfHour)).as("attempts don't matter").isTrue();
        assertThat(week.allowsAnotherAfter(3, now.minus(Duration.ofDays(7)).plus(halfHour), now, halfHour)).as("the retry starts at the end").isTrue();
        assertThat(week.allowsAnotherAfter(3, now.minus(Duration.ofDays(7)).plus(Duration.ofMinutes(29)), now, halfHour)).isFalse();
        assertThat(week.allowsAnotherAfter(1, null, now, halfHour)).as("the first failure starts the clock").isTrue();
        assertThat(week.attempts(3).allowsAnotherAfter(3, now, now, halfHour)).as("a number of attempts").isFalse();
    }

    @Test
    void overrides_change_parts_of_the_policy_in_any_order() {
        for (Map<String, String> overrides : List.of(
            Map.of("topics.work.retry.first-backoff", "1s", "topics.work.retry.max-backoff", "1m", "topics.work.retry.give-up-after", "1h"),
            new TreeMap<>(Map.of("topics.work.retry.give-up-after", "1h", "topics.work.retry.max-backoff", "1m",
                "topics.work.retry.first-backoff", "1s")))) {
            TaskEngine engine = TaskEngine.builder().store(new InMemoryTaskStore())
                .configure("work", tasks -> tasks.topic("work", String.class, batch -> batch.decide(task -> Decision.success())))
                .overrides(overrides)
                .build();
            Retry retry = engine.topics().getFirst().settings().retry();
            assertThat(retry.initial()).isEqualTo(Duration.ofSeconds(1));
            assertThat(retry.max()).isEqualTo(Duration.ofMinutes(1));
            // 1+2+4+8+16+32 = 63 s ramping, then (3,600 - 63) / 60 = 58 more: 7 + 58.
            assertThat(retry.nominalAttempts()).isEqualTo(65);
        }
        TaskEngine never = TaskEngine.builder().store(new InMemoryTaskStore())
            .configure("work", tasks -> tasks.topic("work", String.class, batch -> batch.decide(task -> Decision.success())))
            .overrides(Map.of("topics.work.retry.give-up-after", "never"))
            .build();
        assertThat(never.topics().getFirst().settings().retry().isForever()).isTrue();
    }

    /** An HTTP failure, told apart by its status rather than its type. */
    static final class HttpFailure extends RuntimeException {
        final int status;

        HttpFailure(int status) {
            super("HTTP " + status);
            this.status = status;
        }
    }

    private static Predicate<Throwable> status(int... statuses) {
        return e -> e instanceof HttpFailure http && Arrays.stream(statuses).anyMatch(status -> status == http.status);
    }

    @Test
    void tests_classify_failures_of_one_type_apart() {
        Retry retry = Retry.standard().deadLetterWhen(status(400)).notCountingWhen(status(429, 503));
        assertThat(retry.classify(new HttpFailure(400))).isEqualTo(DEAD_LETTER);
        assertThat(retry.classify(new HttpFailure(429))).isEqualTo(NOT_COUNTED);
        assertThat(retry.classify(new HttpFailure(503))).isEqualTo(NOT_COUNTED);
        assertThat(retry.classify(new HttpFailure(500))).isEqualTo(COUNTED);
        assertThat(retry.classify(null)).as("a failure without an exception").isEqualTo(COUNTED);

        Retry sql = Retry.standard().deadLetterWhen(e -> e instanceof SQLException s && "23505".equals(s.getSQLState()));
        assertThat(sql.classify(new IllegalStateException("insert failed", new SQLException("duplicate", "23505")))).isEqualTo(DEAD_LETTER);
        assertThat(sql.classify(new SQLException("deadlock", "40P01"))).isEqualTo(COUNTED);
    }

    @Test
    void tests_see_the_whole_cause_chain_once_even_when_it_loops() {
        Retry retry = Retry.standard().notCountingWhen(status(503));
        assertThat(retry.classify(new IllegalStateException("wrapped", new RuntimeException("again", new HttpFailure(503))))).isEqualTo(NOT_COUNTED);

        RuntimeException first = new RuntimeException("first");
        RuntimeException second = new RuntimeException("second", first);
        first.initCause(second);
        AtomicInteger seen = new AtomicInteger();
        Retry counting = Retry.standard().notCountingWhen(e -> seen.incrementAndGet() < 0);
        assertThat(counting.classify(first)).isEqualTo(COUNTED);
        assertThat(seen).as("each exception of the loop once").hasValue(2);
    }

    @Test
    void dead_letter_wins_over_not_counted_whichever_was_added_first() {
        Throwable both = new IllegalStateException("call failed", new HttpFailure(400));
        assertThat(Retry.standard().notCounting(IllegalStateException.class).deadLetterWhen(status(400)).classify(both)).isEqualTo(DEAD_LETTER);
        assertThat(Retry.standard().deadLetterAt(HttpFailure.class).notCountingWhen(e -> true).classify(both)).isEqualTo(DEAD_LETTER);
        assertThat(Retry.standard().notCountingWhen(e -> true).classify(new UndecodablePayload(null, new IllegalStateException("bad json"))))
            .as("an undecodable payload always dead-letters").isEqualTo(DEAD_LETTER);
        assertThat(Retry.standard().notCounting(ConnectException.class).notCountingWhen(status(429)).classify(new ConnectException("down")))
            .as("types and tests add up").isEqualTo(NOT_COUNTED);
    }

    @Test
    void a_test_that_throws_doesnt_match() {
        Predicate<Throwable> broken = e -> {
            throw new IllegalStateException("bug in the test");
        };
        Retry retry = Retry.standard().deadLetterWhen(broken).notCountingWhen(broken).notCountingWhen(status(503));
        assertThat(retry.classify(new HttpFailure(500))).isEqualTo(COUNTED);
        assertThat(retry.classify(new HttpFailure(503))).as("the tests after it still run").isEqualTo(NOT_COUNTED);
        assertThat(Retry.standard().deadLetterWhen(e -> {
            throw new StackOverflowError();
        }).classify(new HttpFailure(400))).isEqualTo(COUNTED);
        assertThatThrownBy(() -> Retry.standard().notCountingWhen(null)).isInstanceOf(NullPointerException.class);
    }

    @Test
    void policies_with_the_same_types_are_equal_and_with_a_lambda_only_to_themselves() {
        assertThat(Retry.standard().notCounting(ConnectException.class).deadLetterAt(IllegalArgumentException.class))
            .isEqualTo(Retry.standard().notCounting(ConnectException.class).deadLetterAt(IllegalArgumentException.class))
            .hasSameHashCodeAs(Retry.standard().notCounting(ConnectException.class).deadLetterAt(IllegalArgumentException.class))
            .isNotEqualTo(Retry.standard().deadLetterAt(ConnectException.class).notCounting(IllegalArgumentException.class));
        assertThat(Retry.standard().notCounting(ConnectException.class).toString())
            .endsWith("notCounting=[java.net.ConnectException], deadLetter=[]]");

        Predicate<Throwable> test = status(429);
        assertThat(Retry.standard().notCountingWhen(test)).as("the same instance").isEqualTo(Retry.standard().notCountingWhen(test));
        assertThat(Retry.standard().notCountingWhen(test).attempts(3)).isEqualTo(Retry.standard().attempts(3).notCountingWhen(test));
        assertThat(Retry.standard().notCountingWhen(status(429))).as("another lambda").isNotEqualTo(Retry.standard().notCountingWhen(status(429)));
        assertThat(Retry.standard().notCountingWhen(test).describe()).as("the effective settings show the ramp, not the tests")
            .isEqualTo(Retry.standard().describe());
    }

    @Test
    void overrides_keep_the_policys_tests() throws Exception {
        Retry inCode = Retry.standard().notCountingWhen(status(503));
        TaskEngine engine = TaskEngine.builder().store(new InMemoryTaskStore())
            .configure("work", tasks -> tasks.topic("work", String.class, batch -> batch.decide(task -> Decision.success()),
                topic -> topic.retry(inCode)))
            .overrides(Map.of("topics.work.retry.max-attempts", "5"))
            .build();
        Retry retry = engine.topics().getFirst().settings().retry();
        assertThat(retry.maxAttempts()).isEqualTo(5);
        assertThat(retry.classify(new HttpFailure(503))).isEqualTo(NOT_COUNTED);
    }
}
