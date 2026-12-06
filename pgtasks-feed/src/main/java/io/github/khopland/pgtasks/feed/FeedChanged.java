package io.github.khopland.pgtasks.feed;

/**
 * Thrown in a poll's completion when its partition changed since the poll read it: an operator
 * moved the cursor or paused the partition, or another node's poll committed first. The page is
 * thrown away with everything it pushed, and the poll runs again from what is stored now,
 * without using up an attempt.
 */
final class FeedChanged extends RuntimeException {

    private static final long serialVersionUID = 1L;

    FeedChanged(String message) {
        super(message, null, false, false);
    }
}
