package io.github.khopland.pgtasks.feed.source;

import java.util.function.Consumer;

/**
 * A feed with no position at all: messages are pushed to whoever listens while they listen, and
 * gone otherwise. Redis Pub/Sub, core NATS, a WebSocket or Server-Sent Events stream that can't
 * resume, UDP multicast. Read it through a {@link LiveBridge}, which listens on the node reading
 * a partition and hands over what arrives at most once: what arrives while no node listens, or
 * on a node that loses the partition before it commits, is lost.
 *
 * <p>Use one only where losing messages is acceptable, or where the publisher also keeps them
 * somewhere a {@link CursorSource} can read (a Redis Stream rather than Pub/Sub, JetStream rather
 * than core NATS).
 *
 * @param <E> what a message is
 */
@FunctionalInterface
public interface LiveSource<E> extends FeedSource {

    /**
     * Starts listening to a partition, handing each message to {@code sink} as it arrives, on any
     * thread, until the returned handle is closed. It is closed when the bridge stops listening:
     * when the node hasn't read the partition for a while, or the engine stops.
     */
    AutoCloseable subscribe(String partition, Consumer<? super E> sink) throws Exception;
}
