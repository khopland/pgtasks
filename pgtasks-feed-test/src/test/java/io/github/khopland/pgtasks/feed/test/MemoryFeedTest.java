package io.github.khopland.pgtasks.feed.test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.pgtasks.feed.source.CursorSource;

/** The feed in memory passes the TCK it ships with. */
class MemoryFeedTest extends CursorSourceTck<String, Long> {

    private final AtomicInteger next = new AtomicInteger();

    @Override
    protected CursorSource<String, Long> newSource() {
        return MemoryFeed.partitioned("a", "b");
    }

    @Override
    protected List<String> append(CursorSource<String, Long> source, String partition, int count) {
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            String id = partition + "-" + next.getAndIncrement();
            ((MemoryFeed<String>) source).appendTo(partition, List.of(id));
            ids.add(id);
        }
        return ids;
    }

    @Override
    protected String id(String entry) {
        return entry;
    }
}
