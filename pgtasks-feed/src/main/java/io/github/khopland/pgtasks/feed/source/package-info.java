/**
 * What a feed is read from, by where its position is kept. Implement
 * {@link io.github.khopland.pgtasks.feed.source.CursorSource} for any feed whose position pgtasks
 * keeps (JSON Feed, Atom, Kafka offsets, a change log, a JSON Text Sequence, Redis Streams read by
 * id, ...); {@link io.github.khopland.pgtasks.feed.source.AckSource} for one whose broker keeps it
 * (SQS, RabbitMQ, ...); and {@link io.github.khopland.pgtasks.feed.source.LiveSource}, read through
 * a {@link io.github.khopland.pgtasks.feed.source.LiveBridge} at most once, for one with no
 * position at all (Redis Pub/Sub, core NATS, ...). The shipped sources use nothing else, so a
 * source of your own works the same. Nothing here is null unless marked {@code @Nullable}.
 */
@NullMarked
package io.github.khopland.pgtasks.feed.source;

import org.jspecify.annotations.NullMarked;
