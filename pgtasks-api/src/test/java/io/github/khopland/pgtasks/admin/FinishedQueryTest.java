package io.github.khopland.pgtasks.admin;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import io.github.khopland.pgtasks.Outcome;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class FinishedQueryTest {

    @Test
    void cursor_round_trips_and_rejects_malformed_tokens() {
        Instant instant = Instant.parse("2026-12-05T14:30:15.123456Z");
        FinishedQuery.Cursor cursor = FinishedQuery.Cursor.of(instant, 42L);
        String token = cursor.encode();
        assertThat(FinishedQuery.Cursor.decode(token)).isEqualTo(cursor);

        TaskView finished = TaskView.builder("orders", 42L, "order-1", "succeeded", instant.minusSeconds(5))
            .finished(true)
            .completedAt(instant)
            .build();
        assertThat(FinishedQuery.Cursor.of(finished)).isEqualTo(cursor);

        TaskView unfinished = TaskView.builder("orders", 42L, "order-1", "ready", instant).build();
        assertThatThrownBy(() -> FinishedQuery.Cursor.of(unfinished)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> FinishedQuery.Cursor.decode("")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> FinishedQuery.Cursor.decode("not-a-cursor")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void order_and_outcome_parse_labels_and_reject_unknown_values() {
        assertThat(FinishedQuery.Order.of("newest")).isEqualTo(FinishedQuery.Order.NEWEST_FIRST);
        assertThat(FinishedQuery.Order.of("OLDEST")).isEqualTo(FinishedQuery.Order.OLDEST_FIRST);
        assertThat(FinishedQuery.Order.of("desc")).isEqualTo(FinishedQuery.Order.NEWEST_FIRST);
        assertThat(FinishedQuery.Order.of("asc")).isEqualTo(FinishedQuery.Order.OLDEST_FIRST);
        assertThatThrownBy(() -> FinishedQuery.Order.of("sideways")).isInstanceOf(IllegalArgumentException.class);

        assertThat(Outcome.of("succeeded")).isEqualTo(Outcome.SUCCEEDED);
        assertThat(Outcome.of(" CANCELLED ")).isEqualTo(Outcome.CANCELLED);
        assertThatThrownBy(() -> Outcome.of("bogus")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void matches_applies_cursor_according_to_order() {
        Instant t1 = Instant.parse("2026-12-05T10:00:00Z");
        Instant t2 = Instant.parse("2026-12-05T11:00:00Z");

        FinishedQuery newest = FinishedQuery.ALL.after(FinishedQuery.Cursor.of(t2, 10L));
        assertThat(newest.matches(9L, "a", null, null, Outcome.SUCCEEDED, Map.of(), t1, null, t2)).isTrue();
        assertThat(newest.matches(10L, "a", null, null, Outcome.SUCCEEDED, Map.of(), t1, null, t2)).isFalse();
        assertThat(newest.matches(11L, "a", null, null, Outcome.SUCCEEDED, Map.of(), t1, null, t2)).isFalse();
        assertThat(newest.matches(99L, "a", null, null, Outcome.SUCCEEDED, Map.of(), t1, null, t1)).isTrue();

        FinishedQuery oldest = FinishedQuery.ALL.oldestFirst().after(FinishedQuery.Cursor.of(t1, 10L));
        assertThat(oldest.matches(11L, "a", null, null, Outcome.SUCCEEDED, Map.of(), t1, null, t1)).isTrue();
        assertThat(oldest.matches(10L, "a", null, null, Outcome.SUCCEEDED, Map.of(), t1, null, t1)).isFalse();
        assertThat(oldest.matches(1L, "a", null, null, Outcome.SUCCEEDED, Map.of(), t1, null, t2)).isTrue();
        assertThat(oldest.matches(99L, "a", null, null, Outcome.SUCCEEDED, Map.of(), t1, null, t1.minusSeconds(1))).isFalse();

        assertThat(FinishedQuery.ids(List.of(1L, 2L)).taskIds()).containsExactly(1L, 2L);
    }
}
