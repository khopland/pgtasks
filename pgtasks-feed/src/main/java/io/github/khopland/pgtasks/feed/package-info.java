/**
 * {@link io.github.khopland.pgtasks.feed.Feeds}, an extension that reads feeds across the cluster:
 * each partition of a feed is read by one node at a time, and its cursor moves in the transaction
 * that pushes the tasks made from what was read. Nothing here is null unless marked {@code @Nullable}.
 */
@NullMarked
package io.github.khopland.pgtasks.feed;

import org.jspecify.annotations.NullMarked;
