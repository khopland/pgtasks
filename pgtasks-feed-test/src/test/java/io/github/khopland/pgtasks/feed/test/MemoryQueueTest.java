package io.github.khopland.pgtasks.feed.test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.pgtasks.feed.source.AckSource;

/** The queue in memory passes the TCK it ships with. */
class MemoryQueueTest extends AckSourceTck<String, Long> {

    private static final Duration VISIBILITY = Duration.ofMillis(700);
    private final AtomicInteger next = new AtomicInteger();

    @Override
    protected AckSource<String, Long> newSource() {
        return MemoryQueue.withLanes(2, VISIBILITY);
    }

    @Override
    @SuppressWarnings("unchecked")
    protected List<String> send(AckSource<String, Long> source, int count) {
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            String id = "m" + next.getAndIncrement();
            ((MemoryQueue<String>) source).send(id);
            ids.add(id);
        }
        return ids;
    }

    @Override
    protected String id(String entry) {
        return entry;
    }

    @Override
    protected Duration redelivery() {
        return VISIBILITY;
    }

    @Override
    protected Duration patience() {
        return Duration.ofMillis(300);
    }
}
