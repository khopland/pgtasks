package io.github.khopland.pgtasks.spring;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import io.github.khopland.pgtasks.feed.Feeds;
import io.github.khopland.pgtasks.feed.PartitionStatus;

import org.springframework.boot.health.contributor.AbstractHealthIndicator;
import org.springframework.boot.health.contributor.Health;

/**
 * Health of the feeds this node declares, as {@code feeds} in {@code /actuator/health}.
 *
 * <ul>
 *   <li>UP while the engine runs, with how many partitions there are, how many are paused, and
 *       the partitions whose reads fail: how many times in a row, and since when.</li>
 *   <li>UNKNOWN until the engine runs.</li>
 *   <li>UP on a node that only pushes ({@code pgtasks.enabled=false}), which reads no feed.</li>
 * </ul>
 *
 * A partition whose reads fail doesn't change the status: its reads are retried forever, and
 * restarting the node won't make the source readable. Alert on the {@code pgtasks.feed.failing}
 * gauge instead.
 */
public class FeedHealthIndicator extends AbstractHealthIndicator {

    private static final int FAILING_SHOWN = 10;

    private final Feeds feeds;
    private final boolean processing;

    /** The health of the feeds of a node that processes tasks. */
    public FeedHealthIndicator(Feeds feeds) {
        this(feeds, true);
    }

    /** @param processing false on a node that only pushes, which reports UP */
    public FeedHealthIndicator(Feeds feeds, boolean processing) {
        super("The feeds' health check failed");
        this.feeds = feeds;
        this.processing = processing;
    }

    @Override
    protected void doHealthCheck(Health.Builder builder) {
        if (!processing) {
            builder.up().withDetail("processing", "disabled on this node (pgtasks.enabled=false); it reads no feed");
            return;
        }
        List<PartitionStatus> status;
        try {
            status = feeds.status();
        } catch (IllegalStateException notRunning) {
            builder.unknown().withDetail("feeds", "not running yet");
            return;
        }
        List<PartitionStatus> failing = status.stream().filter(each -> each.failures() > 0).toList();
        builder.up()
            .withDetail("partitions", status.size())
            .withDetail("paused", status.stream().filter(PartitionStatus::paused).count())
            .withDetail("failingPartitions", failing.size());
        if (!failing.isEmpty()) {
            builder.withDetail("failing", failing.stream().limit(FAILING_SHOWN).map(each -> {
                Map<String, Object> partition = new LinkedHashMap<>();
                partition.put("feed", each.feed());
                partition.put("partition", each.partition());
                partition.put("failuresInARow", each.failures());
                Instant since = each.failingSince();
                if (since != null) {
                    partition.put("since", since.toString());
                }
                return partition;
            }).toList());
        }
    }
}
