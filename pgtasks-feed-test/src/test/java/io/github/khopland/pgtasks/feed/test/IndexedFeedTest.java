package io.github.khopland.pgtasks.feed.test;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.pgtasks.feed.source.Bounded;
import io.github.khopland.pgtasks.feed.source.CursorCodec;
import io.github.khopland.pgtasks.feed.source.CursorSource;
import io.github.khopland.pgtasks.feed.source.Page;
import io.github.khopland.pgtasks.feed.source.TimeSeekable;

/** A source with every capability passes the TCK's checks of them too. */
class IndexedFeedTest extends CursorSourceTck<IndexedFeedTest.Entry, Long> {

    record Entry(String id, long index, Instant time) {
    }

    /** Entries numbered from 0, each written a second after the one before, from 2026. */
    static final class Indexed implements CursorSource<Entry, Long>, Bounded<Entry, Long>, TimeSeekable<Long> {

        private static final Instant START = Instant.parse("2026-01-01T00:00:00Z");
        private final List<Entry> entries = new CopyOnWriteArrayList<>();

        List<String> append(int count) {
            List<String> ids = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                long index = entries.size();
                Entry entry = new Entry("e" + index, index, START.plusSeconds(index));
                entries.add(entry);
                ids.add(entry.id());
            }
            return ids;
        }

        @Override
        public CursorCodec<Long> cursors() {
            return CursorCodec.number();
        }

        @Override
        public Long beginning(String partition) {
            return 0L;
        }

        @Override
        public Page<Entry, Long> read(String partition, Long cursor, int max) {
            int from = (int) Math.min(cursor, entries.size());
            int to = Math.min(entries.size(), from + max);
            return Page.of(new ArrayList<>(entries.subList(from, to)), (long) to, to < entries.size());
        }

        @Override
        public Long after(String partition, Entry entry) {
            return entry.index() + 1;
        }

        @Override
        public int compare(String partition, Long left, Long right) {
            return Long.compare(left, right);
        }

        @Override
        public Long at(String partition, Instant time) {
            return entries.stream().filter(entry -> !entry.time().isBefore(time)).findFirst().map(Entry::index).orElse((long) entries.size());
        }
    }

    @Override
    protected CursorSource<Entry, Long> newSource() {
        return new Indexed();
    }

    @Override
    protected List<String> append(CursorSource<Entry, Long> source, String partition, int count) {
        return ((Indexed) source).append(count);
    }

    @Override
    protected String id(Entry entry) {
        return entry.id();
    }

    @Override
    protected Duration patience() {
        return Duration.ZERO;
    }
}
