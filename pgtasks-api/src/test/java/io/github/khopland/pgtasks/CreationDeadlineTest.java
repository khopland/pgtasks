package io.github.khopland.pgtasks;

import java.time.Duration;
import java.time.Instant;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CreationDeadlineTest {

    @Test
    void a_ttl_and_an_absolute_deadline_replace_each_other() {
        Instant at = Instant.parse("2030-01-01T00:00:00Z");
        Creation<String> ttl = Creation.of("a", "x").withExpiresAt(at).withTtl(Duration.ofMinutes(5));
        assertThat(ttl.ttl()).isEqualTo(Duration.ofMinutes(5));
        assertThat(ttl.expiresAt()).isNull();

        Creation<String> absolute = ttl.withExpiresAt(at);
        assertThat(absolute.ttl()).isNull();
        assertThat(absolute.expiresAt()).isEqualTo(at);
        assertThat(absolute).isNotEqualTo(ttl).isEqualTo(Creation.of("a", "x").withExpiresAt(at));
    }

    @Test
    void a_deadline_combines_with_a_delay_a_run_time_or_a_suspension_and_survives_the_other_builders() {
        Creation<String> creation = Creation.of("a", "x").withTtl(Duration.ofHours(1))
            .withDelay(Duration.ofMinutes(5)).withPriority(3).withReference("r").withDedupKey("k").withHeader("h", "v")
            .withRunAt(Instant.EPOCH).asSuspended();
        assertThat(creation.ttl()).isEqualTo(Duration.ofHours(1));
        assertThat(creation.suspended()).isTrue();
        assertThat(creation.toString()).contains("ttl=PT1H");
    }

    @Test
    void a_deadline_the_store_cant_hold_is_refused_where_it_is_made() {
        assertThatThrownBy(() -> Creation.of("a", "x").withTtl(Duration.ZERO))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("must be positive");
        assertThatThrownBy(() -> Creation.of("a", "x").withTtl(Duration.ofSeconds(-1)))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("must be positive");
        assertThatThrownBy(() -> Creation.of("a", "x").withTtl(Duration.ofDays(400_000)))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("at most a thousand years");
        assertThatThrownBy(() -> Creation.of("a", "x").withExpiresAt(Instant.MAX))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("years 1 to 9999");
    }

    @Test
    void expired_is_an_outcome_like_the_others() {
        assertThat(Outcome.of(" Expired ")).isEqualTo(Outcome.EXPIRED);
        assertThat(Outcome.EXPIRED.label()).isEqualTo("expired");
        assertThatThrownBy(() -> Outcome.of("late")).hasMessageContaining("cancelled or expired");
    }
}
