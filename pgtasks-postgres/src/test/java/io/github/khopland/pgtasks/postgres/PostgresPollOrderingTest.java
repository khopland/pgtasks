package io.github.khopland.pgtasks.postgres;

import io.github.khopland.pgtasks.postgres.PostgresStoreFixture.QueueStatistics;
import io.github.khopland.pgtasks.test.tck.PollOrderingTck;
import io.github.khopland.pgtasks.test.tck.StoreFixture;

import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.EnumSource;

@ParameterizedClass(name = "queue statistics: {0}")
@EnumSource(QueueStatistics.class)
class PostgresPollOrderingTest extends PollOrderingTck {

    @Parameter
    QueueStatistics statistics;

    @Override
    protected StoreFixture createFixture() {
        return PostgresStoreFixture.create(statistics);
    }
}
