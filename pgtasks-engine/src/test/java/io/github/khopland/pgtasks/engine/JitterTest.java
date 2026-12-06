package io.github.khopland.pgtasks.engine;

import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.LongStream;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JitterTest {

    private static List<Long> pauses(Jitter jitter, Jitter.Point point) {
        return LongStream.range(0, 1000).mapToObj(call -> jitter.millis(point, call)).toList();
    }

    /** A seed that turns the point on. */
    private static long seedWith(Jitter.Point point) {
        return LongStream.iterate(1, seed -> seed + 1).filter(seed -> new Jitter(seed, 1).points().contains(point)).findFirst().orElseThrow();
    }

    @Test
    void a_seed_gives_the_same_pauses_every_time() {
        long seed = seedWith(Jitter.Point.COMMIT);
        assertThat(pauses(new Jitter(seed, 25), Jitter.Point.COMMIT))
            .isEqualTo(pauses(new Jitter(seed, 25), Jitter.Point.COMMIT))
            .isNotEqualTo(pauses(new Jitter(seedWith(Jitter.Point.CLAIM), 25), Jitter.Point.COMMIT));
    }

    @Test
    void pauses_stay_within_the_maximum() {
        List<Long> pauses = pauses(new Jitter(seedWith(Jitter.Point.RUN), 25), Jitter.Point.RUN);
        assertThat(pauses).allMatch(millis -> millis >= 0 && millis <= 25).contains(0L, 25L);
    }

    @Test
    void a_seed_pauses_at_some_points_and_not_at_the_others() {
        Set<Set<Jitter.Point>> chosen = new HashSet<>();
        for (long seed = 0; seed < 200; seed++) {
            Jitter jitter = new Jitter(seed, 25);
            assertThat(jitter.points()).isNotEmpty();
            for (Jitter.Point point : Jitter.Point.values()) {
                if (!jitter.points().contains(point)) {
                    assertThat(pauses(jitter, point)).containsOnly(0L);
                }
            }
            chosen.add(jitter.points().isEmpty() ? EnumSet.noneOf(Jitter.Point.class) : EnumSet.copyOf(jitter.points()));
        }
        assertThat(chosen).as("most combinations of points come up").hasSizeGreaterThan(20);
    }

    @Test
    void a_maximum_below_one_is_refused() {
        assertThatThrownBy(() -> new Jitter(1, 0)).isInstanceOf(IllegalArgumentException.class);
    }
}
