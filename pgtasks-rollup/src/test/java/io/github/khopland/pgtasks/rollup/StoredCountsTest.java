package io.github.khopland.pgtasks.rollup;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StoredCountsTest {

    @Test
    void expired_tasks_are_stored_and_read_back() {
        Counts counts = Counts.of(1, 2, 3, 4, 5, 6, 7, 8, 9);
        assertThat(StoredRollups.encode(counts)).isEqualTo("1,2,3,4,5,6,7,8,9");
        assertThat(StoredRollups.decode("k", StoredRollups.encode(counts))).isEqualTo(counts);
        assertThat(counts.finished()).isEqualTo(1 + 2 + 3 + 8 + 9);
        assertThat(counts.plus(Counts.of(0, 0, 0, 0, 0, 0, 0, 0, 1)).expired()).isEqualTo(10);
    }

    @Test
    void rollups_stored_before_expiry_read_as_none_expired() {
        assertThat(StoredRollups.decode("k", "1,2,3,4,5,6")).isEqualTo(Counts.of(1, 2, 3, 4, 5, 6));
        assertThat(StoredRollups.decode("k", "1,2,3,4,5,6,7,8")).isEqualTo(Counts.of(1, 2, 3, 4, 5, 6, 7, 8, 0));
        assertThatThrownBy(() -> StoredRollups.decode("k", "1,2,3,4,5,6,7")).isInstanceOf(IllegalStateException.class);
    }
}
