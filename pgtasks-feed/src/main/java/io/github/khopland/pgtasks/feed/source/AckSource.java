package io.github.khopland.pgtasks.feed.source;

import java.util.List;

/**
 * A feed whose position its broker keeps: messages are received, and deleted once they are
 * handled. SQS, RabbitMQ, Pub/Sub, Service Bus, Redis Streams read by a consumer group, a Redis
 * list used as a reliable queue. pgtasks acknowledges what it received only after the tasks made
 * from it have committed, and gives back what it couldn't hand over.
 *
 * <p>A broker hides a received message from other receivers until it is acknowledged or given
 * back, or a timeout passes (SQS's visibility timeout). That timeout must be longer than a poll
 * takes to receive, push and commit, or a message can be received twice at once. A node that dies
 * between the commit and the acknowledgement leaves the message to come back after the timeout:
 * give the tasks a dedup key from the message's id, and make handlers idempotent.
 *
 * <p>The feed's {@linkplain #partitions() partitions} are lanes here: each is received from by one
 * node at a time, so the number of lanes is how many receivers read the queue at once across the
 * cluster. They needn't be anything to the broker.
 *
 * @param <E> what a message is
 * @param <R> what acknowledges one: a receipt handle, a delivery tag, an id
 */
public interface AckSource<E, R> extends FeedSource {

    /**
     * Receives at most {@code max} messages, waiting for one as long as the broker's long polling
     * allows (keep that well under a minute). Empty when there are none. Throws when the broker
     * can't be reached: the receive is retried with backoff, and never given up.
     */
    List<Delivery<E, R>> receive(String lane, int max) throws Exception;

    /** Acknowledges messages whose tasks have committed, so the broker deletes them. */
    void ack(String lane, List<R> receipts) throws Exception;

    /**
     * Gives back messages whose tasks didn't commit, so they can be received again at once. Unless
     * overridden, does nothing, and they come back when the broker's timeout passes.
     */
    default void nack(String lane, List<R> receipts) throws Exception {
    }
}
