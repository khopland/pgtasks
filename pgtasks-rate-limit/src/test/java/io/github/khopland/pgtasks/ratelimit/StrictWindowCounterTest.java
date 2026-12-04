package io.github.khopland.pgtasks.ratelimit;

import java.time.Duration;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class StrictWindowCounterTest {

    @Test
    void enforces_exact_rolling_window_at_boundaries_and_returns_exact_wait_time() {
        StrictWindowCounter counter = new StrictWindowCounter();

        WindowCounter.Admission first = counter.admit(1_000, 1_000, 2, 1);
        assertThat(first.reserved()).isEqualTo(1);
        assertThat(first.waits()).isFalse();

        WindowCounter.Admission second = counter.admit(1_500, 1_000, 2, 5);
        assertThat(second.reserved()).isEqualTo(1);

        // One millisecond before the first admission expires, still full; exact wait is 1ms.
        WindowCounter.Admission blocked = counter.admit(1_999, 1_000, 2, 5);
        assertThat(blocked.waits()).isTrue();
        assertThat(blocked.delay()).isEqualTo(Duration.ofMillis(1));

        // Exactly at oldest + windowMillis, the first admission expires and one slot opens.
        WindowCounter.Admission third = counter.admit(2_000, 1_000, 2, 5);
        assertThat(third.reserved()).isEqualTo(1);

        // Now entries are at 1_500 and 2_000; next slot opens at 2_500 (500ms wait).
        WindowCounter.Admission blockedAgain = counter.admit(2_000, 1_000, 2, 5);
        assertThat(blockedAgain.waits()).isTrue();
        assertThat(blockedAgain.delay()).isEqualTo(Duration.ofMillis(500));

        // After 2_500, only the 2_000 entry remains, so 1 slot is available.
        assertThat(counter.used(2_499, 1_000)).isEqualTo(2);
        assertThat(counter.used(2_500, 1_000)).isEqualTo(1);
        assertThat(counter.used(3_000, 1_000)).isZero();
    }

    @Test
    void never_allows_burst_exceeding_limit_across_fixed_window_boundaries() {
        StrictWindowCounter counter = new StrictWindowCounter();
        // Spend the full limit 1ms before a fixed window boundary.
        assertThat(counter.admit(999, 1_000, 5, 10).reserved()).isEqualTo(5);

        // 1ms into the next fixed window, all 5 are still within the rolling window.
        WindowCounter.Admission across = counter.admit(1_000, 1_000, 5, 10);
        assertThat(across.waits()).isTrue();
        assertThat(across.delay()).isEqualTo(Duration.ofMillis(999));

        // Still blocked at 1_998, opens at 1_999.
        assertThat(counter.admit(1_998, 1_000, 5, 10).delay()).isEqualTo(Duration.ofMillis(1));
        assertThat(counter.admit(1_999, 1_000, 5, 10).reserved()).isEqualTo(5);
    }

    @Test
    void coalesces_same_timestamp_admissions_and_settles_unused_permits() {
        StrictWindowCounter counter = new StrictWindowCounter();
        WindowCounter.Admission a = counter.admit(1_000, 1_000, 10, 4);
        WindowCounter.Admission b = counter.admit(1_000, 1_000, 10, 3);
        assertThat(counter.entries()).as("same timestamp coalesced into one entry").isEqualTo(1);
        assertThat(counter.used(1_000, 1_000)).isEqualTo(7);

        // Node A claimed 1 of 4 (returns 3); remaining at 1_000 is 4.
        counter.settle(a, 1, 1_010);
        assertThat(counter.used(1_010, 1_000)).isEqualTo(4);
        assertThat(counter.entries()).isEqualTo(1);

        // Node B claimed 0 of 3 (returns 3); remaining at 1_000 is 1.
        counter.settle(b, 0, 1_020);
        assertThat(counter.used(1_020, 1_000)).isEqualTo(1);

        // Returning the entire count removes the entry.
        WindowCounter.Admission c = counter.admit(1_100, 1_000, 10, 5);
        assertThat(counter.entries()).isEqualTo(2);
        counter.settle(c, 0, 1_105);
        assertThat(counter.entries()).isEqualTo(1);
        assertThat(counter.used(1_105, 1_000)).isEqualTo(1);
    }

    @Test
    void settle_ignores_expired_entries_and_sliding_mode_admissions() {
        StrictWindowCounter counter = new StrictWindowCounter();
        WindowCounter.Admission early = counter.admit(1_000, 1_000, 10, 5);
        counter.admit(1_500, 1_000, 10, 2);

        // Settle arrives after early expired at t=2_000: early is pruned and 1_500 stays intact.
        counter.settle(early, 0, 2_000);
        assertThat(counter.used(2_000, 1_000)).isEqualTo(2);
        assertThat(counter.entries()).isEqualTo(1);

        // An admission from SLIDING mode is ignored cleanly.
        WindowCounter.Admission slidingAdmission = new WindowCounter.Admission(5, Duration.ZERO, 1_500, 1_000, ClusterRateLimit.Mode.SLIDING);
        counter.settle(slidingAdmission, 0, 2_000);
        assertThat(counter.used(2_000, 1_000)).isEqualTo(2);
    }

    @Test
    void compaction_merges_oldest_entries_into_newer_timestamp_preserving_cap_and_safety() {
        StrictWindowCounter counter = new StrictWindowCounter(4);
        // Four distinct timestamps fill the cap exactly.
        assertThat(counter.admit(100, 1_000, 10, 1).reserved()).isEqualTo(1);
        assertThat(counter.admit(200, 1_000, 10, 2).reserved()).isEqualTo(2);
        assertThat(counter.admit(300, 1_000, 10, 3).reserved()).isEqualTo(3);
        assertThat(counter.admit(400, 1_000, 10, 1).reserved()).isEqualTo(1);
        assertThat(counter.entries()).isEqualTo(4);

        // A fifth distinct timestamp triggers compaction: (100, 1) merges into (200, 2) -> (200, 3).
        assertThat(counter.admit(500, 1_000, 10, 3).reserved()).isEqualTo(3);
        assertThat(counter.entries()).isEqualTo(4);
        assertThat(counter.used(500, 1_000)).isEqualTo(10);

        // At t=1_100, (100, 1) would have expired without compaction, but conservative merge into
        // ts=200 keeps the count at 10 until t=1_200, guaranteeing the limit can never be exceeded.
        assertThat(counter.used(1_100, 1_000)).isEqualTo(10);
        assertThat(counter.admit(1_100, 1_000, 10, 1).waits()).isTrue();
        assertThat(counter.admit(1_100, 1_000, 10, 1).delay()).isEqualTo(Duration.ofMillis(100));

        // At t=1_200, the merged (200, 3) expires cleanly, freeing 3 slots.
        assertThat(counter.used(1_200, 1_000)).isEqualTo(7);
        assertThat(counter.admit(1_200, 1_000, 10, 5).reserved()).isEqualTo(3);

        // Default 512 cap stays bounded under many distinct timestamps.
        StrictWindowCounter defaultCap = new StrictWindowCounter();
        for (int i = 0; i < 600; i++) {
            assertThat(defaultCap.admit(10_000 + i, 60_000, 10_000, 1).reserved()).isEqualTo(1);
        }
        assertThat(defaultCap.entries()).isEqualTo(StrictWindowCounter.DEFAULT_MAX_ENTRIES);
        assertThat(defaultCap.used(10_600, 60_000)).isEqualTo(600);
    }

    @Test
    void encodes_decodes_and_switches_cleanly_between_sliding_and_strict_formats() {
        StrictWindowCounter empty = new StrictWindowCounter();
        assertThat(empty.encode()).isEqualTo("strict");
        StrictWindowCounter decodedEmpty = StrictWindowCounter.decode("strict");
        assertThat(decodedEmpty.changed()).isFalse();
        assertThat(decodedEmpty.entries()).isZero();

        StrictWindowCounter populated = new StrictWindowCounter();
        populated.admit(1_000, 5_000, 10, 3);
        populated.admit(2_500, 5_000, 10, 4);
        String encoded = populated.encode();
        assertThat(encoded).isEqualTo("strict 1000:3,2500:4");

        StrictWindowCounter roundTrip = StrictWindowCounter.decode(encoded);
        assertThat(roundTrip.changed()).isFalse();
        assertThat(roundTrip.entries()).isEqualTo(2);
        assertThat(roundTrip.used(3_000, 5_000)).isEqualTo(7);

        // Switching from SLIDING to STRICT detects the old format and starts fresh without crashing.
        SlidingCounter sliding = new SlidingCounter(1_000, 2, 5);
        WindowCounter switchedToStrict = SharedWindows.decode(sliding.encode(), ClusterRateLimit.Mode.STRICT);
        assertThat(switchedToStrict).isInstanceOf(StrictWindowCounter.class);
        assertThat(switchedToStrict.used(1_500, 1_000)).isZero();

        // Switching from STRICT to SLIDING detects the strict prefix and starts fresh without crashing.
        WindowCounter switchedToSliding = SharedWindows.decode(encoded, ClusterRateLimit.Mode.SLIDING);
        assertThat(switchedToSliding).isInstanceOf(SlidingCounter.class);
        assertThat(switchedToSliding.used(3_000, 5_000)).isZero();

        // Corrupted data still throws in both modes.
        assertThatThrownBy(() -> SharedWindows.decode("corrupted", ClusterRateLimit.Mode.STRICT))
            .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> SharedWindows.decode("corrupted", ClusterRateLimit.Mode.SLIDING))
            .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> StrictWindowCounter.decode("strict 1000:0"))
            .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> StrictWindowCounter.decode("strict bad"))
            .isInstanceOf(IllegalStateException.class);
    }
}
