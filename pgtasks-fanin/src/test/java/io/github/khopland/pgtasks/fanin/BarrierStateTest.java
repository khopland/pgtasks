package io.github.khopland.pgtasks.fanin;

import java.time.Instant;
import java.util.EnumMap;
import java.util.Map;

import io.github.khopland.pgtasks.engine.TaskObserver;
import io.github.khopland.pgtasks.engine.extension.BatchListener;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class BarrierStateTest {

    private static final Instant OPENED = Instant.ofEpochMilli(1_764_000_000_123L);

    @Test
    void every_result_maps_to_a_documented_child_state() {
        Map<TaskObserver.Result, FanIn.ChildState> mapping = new EnumMap<>(TaskObserver.Result.class);
        for (TaskObserver.Result result : TaskObserver.Result.values()) {
            mapping.put(result, FanIn.classify(new BatchListener.Completed(1, "c", 1, result)));
        }
        assertThat(mapping).containsExactlyInAnyOrderEntriesOf(Map.of(
            TaskObserver.Result.SUCCEEDED, FanIn.ChildState.SUCCEEDED,
            TaskObserver.Result.FILTERED, FanIn.ChildState.SUCCEEDED,
            TaskObserver.Result.SUSPENDED, FanIn.ChildState.PENDING,
            TaskObserver.Result.DELAYED, FanIn.ChildState.PENDING,
            TaskObserver.Result.UNAVAILABLE, FanIn.ChildState.PENDING,
            TaskObserver.Result.RETRYING, FanIn.ChildState.PENDING,
            TaskObserver.Result.DEAD_LETTERED, FanIn.ChildState.PENDING,
            TaskObserver.Result.DISCARDED, FanIn.ChildState.UNSUCCESSFUL,
            TaskObserver.Result.CANCELLED, FanIn.ChildState.UNSUCCESSFUL,
            TaskObserver.Result.EXPIRED, FanIn.ChildState.UNSUCCESSFUL));
    }

    @Test
    void a_failure_while_running_never_finishes_a_child() {
        BatchListener.Completed faulted = new BatchListener.Completed(1, "c", 1, TaskObserver.Result.DEAD_LETTERED)
            .withFailure(BatchListener.Failure.TASK_FAULT, null);
        assertThat(FanIn.classify(faulted)).isEqualTo(FanIn.ChildState.PENDING);
    }

    @Test
    void reads_the_0_3_0_format() {
        BarrierState state = BarrierState.decode("b/r/k", "5,3," + OPENED.toEpochMilli());
        assertThat(state).isEqualTo(new BarrierState(5, 3, Map.of(), null, OPENED));
        assertThat(state.unsuccessful()).isZero();
        assertThat(state.encode()).isEqualTo("2|5|3|" + OPENED.toEpochMilli() + "||||");
    }

    @Test
    void round_trips_counts_and_an_identifier_with_any_characters() {
        BarrierState state = BarrierState.opened(10, OPENED)
            .plus(2, Map.of("CANCELLED", 1), new BarrierState.FirstFailure(42, "CANCELLED", "a|b,c=d|"))
            .plus(1, Map.of("DISCARDED", 2, "CANCELLED", 1), new BarrierState.FirstFailure(43, "DISCARDED", "ignored"));
        String encoded = state.encode();
        assertThat(encoded).isEqualTo("2|10|3|" + OPENED.toEpochMilli() + "|CANCELLED=2,DISCARDED=2|42|CANCELLED|a|b,c=d|");
        BarrierState decoded = BarrierState.decode("b/r/k", encoded);
        assertThat(decoded).isEqualTo(state);
        assertThat(decoded.unsuccessful()).isEqualTo(4);
        assertThat(decoded.finished()).isEqualTo(7);

        JoinSummary summary = decoded.summary("r", "k", JoinSummary.Reason.COMPLETED);
        assertThat(summary.unsuccessfulResults())
            .containsExactly(Map.entry(TaskObserver.Result.DISCARDED, 2), Map.entry(TaskObserver.Result.CANCELLED, 2));
        assertThat(summary.firstUnsuccessful()).isEqualTo(new JoinSummary.Child(42, "a|b,c=d|", TaskObserver.Result.CANCELLED));
        assertThat(summary.allSucceeded()).isFalse();
    }

    @Test
    void a_result_a_newer_node_wrote_still_counts() {
        BarrierState decoded = BarrierState.decode("b/r/k", "2|3|1|" + OPENED.toEpochMilli() + "|ABANDONED=1|7|ABANDONED|x");
        assertThat(decoded.unsuccessful()).isEqualTo(1);
        assertThat(decoded.finished()).isEqualTo(2);
        JoinSummary summary = decoded.summary("r", "k", JoinSummary.Reason.TRIGGERED);
        assertThat(summary.unsuccessful()).isEqualTo(1);
        assertThat(summary.unsuccessfulResults()).isEmpty();
        assertThat(summary.firstUnsuccessful()).isNull();
    }

    @Test
    void corrupted_values_say_which_entry() {
        assertThatThrownBy(() -> BarrierState.decode("b/r/k", "nonsense"))
            .isInstanceOf(IllegalStateException.class).hasMessageContaining("b/r/k");
        assertThatThrownBy(() -> BarrierState.decode("b/r/k", "2|1|0"))
            .isInstanceOf(IllegalStateException.class).hasMessageContaining("b/r/k");
    }
}
