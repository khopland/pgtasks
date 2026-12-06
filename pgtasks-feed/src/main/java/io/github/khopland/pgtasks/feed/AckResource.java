package io.github.khopland.pgtasks.feed;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import io.github.khopland.pgtasks.BatchResource;
import io.github.khopland.pgtasks.Decisions;
import io.github.khopland.pgtasks.Task;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.feed.source.AckSource;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * What a batch of an acknowledged feed received: acknowledged once the completion that pushed its
 * tasks has committed, and given back otherwise, when the batch is over (a failed read, a
 * completion rolled back, a node stopping).
 *
 * @param <E> a message
 * @param <R> its receipt
 */
final class AckResource<E, R> implements BatchResource<AckResource.Acks<E, R>> {

    private static final Logger LOGGER = LoggerFactory.getLogger(AckResource.class);

    private final Feed<E, R> feed;

    AckResource(Feed<E, R> feed) {
        this.feed = feed;
    }

    @Override
    public Acks<E, R> open(TopicRef<?> topic, List<Task<?>> tasks) {
        return new Acks<>(feed);
    }

    @Override
    public void afterCommit(Acks<E, R> acks, Decisions decisions) {
        for (Decisions.Verdict verdict : decisions.verdicts()) {
            if (verdict.decision().continues()) {
                acks.ack(verdict.task().id());
            }
        }
    }

    @Override
    public String toString() {
        return "acknowledgements of feed " + feed.name();
    }

    /** The receipts of one batch, by the poll task that received them. */
    static final class Acks<E, R> implements AutoCloseable {

        private record Held<R>(String lane, List<R> receipts) {
        }

        private final Feed<E, R> feed;
        private final Map<Long, Held<R>> held = new LinkedHashMap<>();

        Acks(Feed<E, R> feed) {
            this.feed = feed;
        }

        synchronized void hold(long taskId, String lane, List<R> receipts) {
            held.put(taskId, new Held<>(lane, List.copyOf(receipts)));
        }

        void ack(long taskId) {
            Held<R> receipts;
            synchronized (this) {
                receipts = held.remove(taskId);
            }
            if (receipts == null) {
                return;
            }
            AckSource<E, R> source = feed.ackSource();
            try {
                source.ack(receipts.lane(), receipts.receipts());
            } catch (Exception e) {
                // Committed: the tasks exist. The messages come back after the broker's timeout,
                // and their dedup keys or idempotent handlers take care of them.
                LOGGER.warn("Acknowledging {} message(s) of lane {} of feed {} failed after their tasks committed; they will be received again",
                    receipts.receipts().size(), receipts.lane(), feed.name(), e);
            }
        }

        /** Gives back whatever wasn't acknowledged. */
        @Override
        public void close() {
            List<Held<R>> left;
            synchronized (this) {
                left = List.copyOf(held.values());
                held.clear();
            }
            for (Held<R> receipts : left) {
                try {
                    feed.ackSource().nack(receipts.lane(), receipts.receipts());
                } catch (Exception e) {
                    LOGGER.warn("Giving back {} message(s) of lane {} of feed {} failed; they come back after the broker's timeout",
                        receipts.receipts().size(), receipts.lane(), feed.name(), e);
                }
            }
        }
    }
}
