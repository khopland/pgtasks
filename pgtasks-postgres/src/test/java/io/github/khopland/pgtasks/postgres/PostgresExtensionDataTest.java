package io.github.khopland.pgtasks.postgres;

import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import io.github.khopland.pgtasks.postgres.PostgresStoreFixture.QueueStatistics;
import io.github.khopland.pgtasks.spi.ExtensionEntry;
import io.github.khopland.pgtasks.spi.StoreTransaction;
import io.github.khopland.pgtasks.test.tck.ExtensionDataTck;
import io.github.khopland.pgtasks.test.tck.StoreFixture;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.EnumSource;

import static org.assertj.core.api.Assertions.assertThat;

@ParameterizedClass(name = "queue statistics: {0}")
@EnumSource(QueueStatistics.class)
class PostgresExtensionDataTest extends ExtensionDataTck {

    @Parameter
    QueueStatistics statistics;

    @Override
    protected StoreFixture createFixture() {
        return PostgresStoreFixture.create(statistics);
    }

    @Test
    void extension_entry_for_update_blocks_until_first_transaction_commits() throws Exception {
        fixture().inTransaction(tx -> fixture().store().putExtensionEntry(tx, "hot", "counter", "1", null));

        CountDownLatch locked = new CountDownLatch(1);
        CountDownLatch secondStarted = new CountDownLatch(1);
        CountDownLatch secondAcquired = new CountDownLatch(1);
        ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            Future<Optional<ExtensionEntry>> second = pool.submit(() -> {
                locked.await(5, TimeUnit.SECONDS);
                secondStarted.countDown();
                try (StoreTransaction tx = fixture().store().begin()) {
                    Optional<ExtensionEntry> seen = fixture().store().extensionEntryForUpdate(tx, "hot", "counter");
                    secondAcquired.countDown();
                    tx.commit();
                    return seen;
                }
            });

            long written;
            try (StoreTransaction tx = fixture().store().begin()) {
                ExtensionEntry first = fixture().store().extensionEntryForUpdate(tx, "hot", "counter").orElseThrow();
                assertThat(first.value()).isEqualTo("1");
                locked.countDown();
                assertThat(secondStarted.await(5, TimeUnit.SECONDS)).isTrue();
                // Second transaction must block on FOR UPDATE while the first transaction holds the row lock.
                assertThat(secondAcquired.await(150, TimeUnit.MILLISECONDS)).isFalse();
                written = fixture().store().putExtensionEntry(tx, "hot", "counter", "2", first.version()).orElseThrow().version();
                tx.commit();
            }

            Optional<ExtensionEntry> seenBySecond = second.get(5, TimeUnit.SECONDS);
            assertThat(seenBySecond).isPresent();
            assertThat(seenBySecond.orElseThrow().value()).isEqualTo("2");
            assertThat(seenBySecond.orElseThrow().version()).isEqualTo(written);
        } finally {
            pool.shutdownNow();
        }
    }
}
