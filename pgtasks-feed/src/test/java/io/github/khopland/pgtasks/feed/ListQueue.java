package io.github.khopland.pgtasks.feed;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import io.github.khopland.pgtasks.feed.source.AckSource;
import io.github.khopland.pgtasks.feed.source.Delivery;

/**
 * A queue in memory with a visibility timeout in real time: a received message is hidden until it
 * is acknowledged (deleted), given back, or the timeout passes. Its lanes are names only.
 */
final class ListQueue implements AckSource<String, String> {

    private final int lanes;
    private final long visibilityMillis;
    /** Message to when it is visible again; 0 for now. */
    private final Map<String, Long> messages = new LinkedHashMap<>();
    final AtomicInteger acked = new AtomicInteger();
    final AtomicInteger nacked = new AtomicInteger();
    final AtomicBoolean overlapped = new AtomicBoolean();
    private final Map<String, AtomicInteger> receiving = new ConcurrentHashMap<>();

    ListQueue(int lanes, long visibilityMillis) {
        this.lanes = lanes;
        this.visibilityMillis = visibilityMillis;
    }

    synchronized List<String> send(String prefix, int count) {
        List<String> sent = IntStream.range(0, count).mapToObj(i -> prefix + i).toList();
        sent.forEach(message -> messages.put(message, 0L));
        return sent;
    }

    synchronized int size() {
        return messages.size();
    }

    @Override
    public List<String> partitions() {
        return IntStream.range(0, lanes).mapToObj(String::valueOf).toList();
    }

    @Override
    public List<Delivery<String, String>> receive(String lane, int max) {
        AtomicInteger now = receiving.computeIfAbsent(lane, ignored -> new AtomicInteger());
        if (now.incrementAndGet() > 1) {
            overlapped.set(true);
        }
        try {
            synchronized (this) {
                long time = System.currentTimeMillis();
                List<Delivery<String, String>> received = new ArrayList<>();
                for (Map.Entry<String, Long> message : messages.entrySet()) {
                    if (received.size() == max) {
                        break;
                    }
                    if (message.getValue() <= time) {
                        message.setValue(time + visibilityMillis);
                        received.add(Delivery.of(message.getKey(), message.getKey()));
                    }
                }
                return received;
            }
        } finally {
            now.decrementAndGet();
        }
    }

    @Override
    public synchronized void ack(String lane, List<String> receipts) {
        receipts.forEach(messages::remove);
        acked.addAndGet(receipts.size());
    }

    @Override
    public synchronized void nack(String lane, List<String> receipts) {
        receipts.forEach(receipt -> messages.computeIfPresent(receipt, (message, visible) -> 0L));
        nacked.addAndGet(receipts.size());
    }
}
