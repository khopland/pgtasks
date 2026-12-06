package io.github.khopland.pgtasks;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;

import io.github.khopland.pgtasks.admin.FinishedQuery;
import io.github.khopland.pgtasks.admin.QueueState;
import io.github.khopland.pgtasks.admin.TaskQuery;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CreationGroupTest {

    @Test
    void a_group_survives_every_other_builder_and_takes_part_in_equality() {
        Creation<String> creation = Creation.of("a", "x").withGroup("tenant-1")
            .withDelay(Duration.ofMinutes(5)).withPriority(3).withReference("r").withDedupKey("k").withHeader("h", "v")
            .withRunAt(Instant.EPOCH).asSuspended().withTtl(Duration.ofHours(1)).withExpiresAt(Instant.EPOCH);
        assertThat(creation.group()).isEqualTo("tenant-1");
        assertThat(creation.toString()).contains("group=tenant-1");
        assertThat(Creation.of("a", "x").group()).isNull();
        assertThat(Creation.of("a", "x").withGroup("g")).isEqualTo(Creation.of("a", "x").withGroup("g"))
            .hasSameHashCodeAs(Creation.of("a", "x").withGroup("g"))
            .isNotEqualTo(Creation.of("a", "x").withGroup("h"))
            .isNotEqualTo(Creation.of("a", "x"));
    }

    @Test
    void a_group_the_store_cant_index_is_refused_where_it_is_made() {
        assertThatThrownBy(() -> Creation.of("a", "x").withGroup(""))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("group must not be empty");
        assertThatThrownBy(() -> Creation.of("a", "x").withGroup("x".repeat(Creation.MAX_KEY_BYTES + 1)))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("group is");
        assertThatThrownBy(() -> Creation.of("a", "x").withGroup("a\u0000b"))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Creation.of("a", "x").withGroup(null))
            .isInstanceOf(NullPointerException.class);
    }

    @Test
    void queries_narrow_by_group() {
        Instant at = Instant.EPOCH;
        TaskQuery query = TaskQuery.ALL.withGroup("g");
        assertThat(query.group()).isEqualTo("g");
        assertThat(query.matches(1, "a", null, "g", QueueState.READY, Map.of(), at, null, null)).isTrue();
        assertThat(query.matches(1, "a", null, "h", QueueState.READY, Map.of(), at, null, null)).isFalse();
        assertThat(query.matches(1, "a", null, null, QueueState.READY, Map.of(), at, null, null)).isFalse();
        assertThat(TaskQuery.ALL.matches(1, "a", null, null, QueueState.READY, Map.of(), at, null, null)).isTrue();
        assertThat(query).isNotEqualTo(TaskQuery.ALL).isEqualTo(TaskQuery.ALL.withGroup("g"));

        FinishedQuery finished = FinishedQuery.ALL.withGroup("g");
        assertThat(finished.group()).isEqualTo("g");
        assertThat(finished.matches(1, "a", null, "g", Outcome.SUCCEEDED, Map.of(), at, null, at)).isTrue();
        assertThat(finished.matches(1, "a", null, null, Outcome.SUCCEEDED, Map.of(), at, null, at)).isFalse();
        assertThat(finished.toString()).contains("group=g");
    }
}
