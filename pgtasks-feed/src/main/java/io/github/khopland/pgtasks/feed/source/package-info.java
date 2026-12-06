/**
 * What a feed is read from: implement {@link io.github.khopland.pgtasks.feed.source.CursorSource}
 * for any feed whose position pgtasks keeps (JSON Feed, Atom, Kafka offsets, a change log, a JSON
 * Text Sequence, Redis Streams read by id, ...). The shipped sources use nothing else, so a source
 * of your own works the same. Nothing here is null unless marked {@code @Nullable}.
 */
@NullMarked
package io.github.khopland.pgtasks.feed.source;

import org.jspecify.annotations.NullMarked;
