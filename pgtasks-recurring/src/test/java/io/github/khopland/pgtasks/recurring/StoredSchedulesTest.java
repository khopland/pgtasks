package io.github.khopland.pgtasks.recurring;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Set;

import io.github.khopland.pgtasks.engine.TaskEngine;
import io.github.khopland.pgtasks.engine.extension.Extension;
import io.github.khopland.pgtasks.engine.extension.ExtensionContext;
import io.github.khopland.pgtasks.junit.EveryStore;
import io.github.khopland.pgtasks.spi.ManualClock;
import io.github.khopland.pgtasks.spi.TaskStore;

import static org.assertj.core.api.Assertions.assertThat;

/** The schedules in the extension's data, on every store. */
class StoredSchedulesTest {

    private static final StoredSchedules.Key NIGHTLY = new StoredSchedules.Key("reports", "nightly");
    private static final StoredSchedules.Key HOURLY = new StoredSchedules.Key("reports", "hourly");

    /** The schedules of an engine on the store, and its context to run transactions in. */
    private record Fixture(ExtensionContext context, StoredSchedules schedules, TaskStore store) {

        static Fixture on(TaskStore store) {
            ExtensionContext[] kept = new ExtensionContext[1];
            TaskEngine.builder().store(store).extension(Extension.of("Recurring", context -> kept[0] = context)).build().prepare();
            return new Fixture(kept[0], new StoredSchedules(kept[0].data(), store.clock()), store);
        }

        Instant now() {
            return store.clock().instant().truncatedTo(ChronoUnit.MILLIS);
        }

        void declare(StoredSchedules.Declaration... declared) {
            context.transact("Declaring", transaction -> {
                schedules.declare(transaction, List.of(declared));
                return null;
            });
        }

        List<StoredSchedules.Row> list() {
            return context.transact("Listing", schedules::list);
        }

        List<StoredSchedules.Row> due(StoredSchedules.Key... keys) {
            return context.transact("Finding the due", transaction -> schedules.due(transaction, Set.of(keys), 10));
        }

        boolean fired(StoredSchedules.Row row, Instant firedAt, Instant next) {
            Boolean moved = context.transact("Firing", transaction -> schedules.fired(transaction, row, firedAt, next));
            return moved;
        }
    }

    @EveryStore
    void declaring_adds_a_schedule_and_keeps_its_next_run_while_its_cron_and_zone_stay(TaskStore store) {
        Fixture fixture = Fixture.on(store);
        Instant soon = fixture.now().plus(Duration.ofHours(1));
        fixture.declare(new StoredSchedules.Declaration(NIGHTLY, "0 2 * * *", "UTC", soon));
        fixture.declare(new StoredSchedules.Declaration(NIGHTLY, "0 2 * * *", "UTC", soon.plus(Duration.ofDays(1))));
        assertThat(fixture.list()).singleElement().satisfies(row -> {
            assertThat(row.nextRunAt()).as("the same cron and zone keep the stored next run").isEqualTo(soon);
            assertThat(row.lastRunAt()).isNull();
            assertThat(row.seenAt()).isNotNull();
        });

        fixture.declare(new StoredSchedules.Declaration(NIGHTLY, "0 3 * * *", "UTC", soon.plus(Duration.ofHours(1))));
        assertThat(fixture.list()).singleElement().satisfies(row -> {
            assertThat(row.cron()).isEqualTo("0 3 * * *");
            assertThat(row.nextRunAt()).as("a new cron moves it").isEqualTo(soon.plus(Duration.ofHours(1)));
        });
    }

    @EveryStore
    void due_schedules_are_the_ones_asked_for_whose_run_has_come_earliest_first(TaskStore store) {
        Fixture fixture = Fixture.on(store);
        Instant now = fixture.now();
        fixture.declare(new StoredSchedules.Declaration(NIGHTLY, "0 2 * * *", "UTC", now.minus(Duration.ofMinutes(1))),
            new StoredSchedules.Declaration(HOURLY, "0 * * * *", "UTC", now.minus(Duration.ofMinutes(5))),
            new StoredSchedules.Declaration(new StoredSchedules.Key("reports", "later"), "0 * * * *", "UTC", now.plus(Duration.ofHours(1))));

        assertThat(fixture.due(NIGHTLY, HOURLY, new StoredSchedules.Key("reports", "later"))).extracting(row -> row.key().name())
            .containsExactly("hourly", "nightly");
        assertThat(fixture.due(NIGHTLY)).as("only those asked for").extracting(row -> row.key().name()).containsExactly("nightly");
    }

    @EveryStore
    void firing_moves_a_schedule_on_once_whoever_read_it(TaskStore store) {
        Fixture fixture = Fixture.on(store);
        Instant now = fixture.now();
        fixture.declare(new StoredSchedules.Declaration(NIGHTLY, "0 2 * * *", "UTC", now.minus(Duration.ofMinutes(1))));
        StoredSchedules.Row read = fixture.due(NIGHTLY).getFirst();
        StoredSchedules.Row alsoRead = fixture.due(NIGHTLY).getFirst();

        assertThat(fixture.fired(read, now, now.plus(Duration.ofDays(1)))).isTrue();
        assertThat(fixture.fired(alsoRead, now, now.plus(Duration.ofDays(1)))).as("another node read it before it moved on").isFalse();
        assertThat(fixture.due(NIGHTLY)).isEmpty();
        assertThat(fixture.list()).singleElement().satisfies(row -> {
            assertThat(row.lastRunAt()).isEqualTo(now);
            assertThat(row.nextRunAt()).isEqualTo(now.plus(Duration.ofDays(1)));
        });

        Boolean dueNow = fixture.context().transact("Running now", transaction -> fixture.schedules().dueNow(transaction, NIGHTLY));
        assertThat(dueNow).isTrue();
        assertThat(fixture.due(NIGHTLY)).hasSize(1);
        Boolean missing = fixture.context().transact("Running now", transaction -> fixture.schedules().dueNow(transaction, HOURLY));
        assertThat(missing).as("not stored").isFalse();
    }

    @EveryStore
    void schedules_no_node_has_seen_since_a_time_are_forgotten(TaskStore store) throws Exception {
        Fixture fixture = Fixture.on(store);
        Instant now = fixture.now();
        fixture.declare(new StoredSchedules.Declaration(NIGHTLY, "0 2 * * *", "UTC", now.plus(Duration.ofDays(1))),
            new StoredSchedules.Declaration(HOURLY, "0 * * * *", "UTC", now.plus(Duration.ofHours(1))));
        Instant staleSeenAt = fixture.list().stream()
            .filter(row -> row.key().equals(NIGHTLY))
            .map(StoredSchedules.Row::seenAt)
            .findFirst()
            .orElseThrow();
        if (store.clock() instanceof ManualClock clock) {
            clock.advance(Duration.ofDays(31));
        } else {
            Thread.sleep(50);
        }
        fixture.context().transact("Seeing", transaction -> {
            fixture.schedules().seen(transaction, List.of(HOURLY));
            return null;
        });
        Instant refreshedSeenAt = fixture.list().stream()
            .filter(row -> row.key().equals(HOURLY))
            .map(StoredSchedules.Row::seenAt)
            .findFirst()
            .orElseThrow();
        assertThat(refreshedSeenAt).isAfter(staleSeenAt);
        Instant before = staleSeenAt.plusNanos(Duration.between(staleSeenAt, refreshedSeenAt).toNanos() / 2);
        Integer forgotten = fixture.context().transact("Forgetting", transaction -> fixture.schedules().forget(transaction, before));

        assertThat(forgotten).isEqualTo(1);
        assertThat(fixture.list()).extracting(row -> row.key().name()).containsExactly("hourly");
    }
}
