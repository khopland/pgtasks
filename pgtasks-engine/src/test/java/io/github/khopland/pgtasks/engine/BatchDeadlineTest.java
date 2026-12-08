package io.github.khopland.pgtasks.engine;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class BatchDeadlineTest {

    private static final Instant NOW = Instant.parse("2026-12-08T12:00:00Z");

    private final AtomicLong nanos = new AtomicLong(1_000);
    private final BatchDeadline deadline = new BatchDeadline(Duration.ofMinutes(1), InstantSource.fixed(NOW), nanos::get);

    @Test
    void starts_at_the_batch_deadline() {
        assertThat(deadline.remainingNanos()).isEqualTo(Duration.ofMinutes(1).toNanos());
        assertThat(deadline.instant()).isEqualTo(NOW.plus(Duration.ofMinutes(1)));
        assertThat(deadline.extended()).isFalse();
        assertThat(deadline.exceeded()).isEqualTo("Batch deadline of PT1M exceeded");
    }

    @Test
    void an_extension_moves_it_later_but_never_earlier() {
        assertThat(deadline.extend(Duration.ofSeconds(10))).as("earlier than now").isEqualTo(NOW.plus(Duration.ofMinutes(1)));
        assertThat(deadline.extended()).isFalse();

        nanos.addAndGet(Duration.ofSeconds(50).toNanos());
        assertThat(deadline.extend(Duration.ofMinutes(5))).isEqualTo(NOW.plus(Duration.ofMinutes(5)));
        assertThat(deadline.extended()).isTrue();
        assertThat(deadline.remainingNanos()).isEqualTo(Duration.ofMinutes(5).toNanos());
        assertThat(deadline.exceeded()).contains("extended to");
    }

    @Test
    void once_passed_it_stays_put() {
        nanos.addAndGet(Duration.ofSeconds(30).toNanos());
        assertThat(deadline.pass()).as("not due yet").isFalse();
        assertThat(deadline.extend(Duration.ofMinutes(2))).isEqualTo(NOW.plus(Duration.ofMinutes(2)));

        nanos.addAndGet(Duration.ofMinutes(2).toNanos());
        assertThat(deadline.remainingNanos()).isZero();
        assertThat(deadline.pass()).isTrue();
        assertThat(deadline.extend(Duration.ofHours(1))).as("too late").isEqualTo(NOW);
        assertThat(deadline.remainingNanos()).isZero();
    }

    @Test
    void refuses_a_negative_or_endless_extension() {
        assertThatThrownBy(() -> deadline.extend(Duration.ofSeconds(-1))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> deadline.extend(Duration.ofDays(366))).isInstanceOf(IllegalArgumentException.class);
        assertThat(deadline.extend(Duration.ofDays(365))).isEqualTo(NOW.plus(Duration.ofDays(365)));
    }
}
