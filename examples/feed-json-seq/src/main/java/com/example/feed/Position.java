package com.example.feed;

import java.util.Comparator;

import io.github.khopland.pgtasks.feed.source.CursorCodec;

/**
 * A place in a partition of a {@link JsonSeqLog}: a segment, and a byte offset into it. A
 * composite cursor, stored as {@code segment:offset}.
 *
 * @param segment the segment's number
 * @param offset  the offset of the byte after the last record read, or 0 before the segment's first
 */
public record Position(long segment, long offset) implements Comparable<Position> {

    /** Before every segment there is. */
    public static final Position BEGINNING = new Position(0, 0);

    /** Stores a position as {@code segment:offset}. */
    public static final CursorCodec<Position> CODEC = CursorCodec.of(Position::toString, Position::parse);

    private static final Comparator<Position> ORDER = Comparator.comparingLong(Position::segment).thenComparingLong(Position::offset);

    public Position {
        if (segment < 0 || offset < 0) {
            throw new IllegalArgumentException("A position is a segment and an offset, neither negative, not " + segment + ":" + offset);
        }
    }

    /** The position {@code segment:offset} stands for. */
    public static Position parse(String text) {
        int colon = text.indexOf(':');
        try {
            if (colon > 0) {
                return new Position(Long.parseLong(text.substring(0, colon)), Long.parseLong(text.substring(colon + 1)));
            }
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Not a position: '" + text + "'", e);
        }
        throw new IllegalArgumentException("Not a position: '" + text + "'");
    }

    /** By segment, then offset. */
    @Override
    public int compareTo(Position other) {
        return ORDER.compare(this, other);
    }

    @Override
    public String toString() {
        return segment + ":" + offset;
    }
}
