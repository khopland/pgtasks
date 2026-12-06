package io.github.khopland.pgtasks.feed.source;

import java.util.Objects;
import java.util.function.Function;

/**
 * How a source's cursors are stored, as text of at most 64 KiB: an offset, an id, a link, or
 * something composite such as one sequence number per shard.
 *
 * @param <C> the cursor
 */
public interface CursorCodec<C> {

    /** The cursor as text. Decoding it gives an equal cursor. */
    String encode(C cursor);

    /** The cursor this text stands for; throws {@link IllegalArgumentException} for text that isn't one. */
    C decode(String text);

    /** Cursors that are text already. */
    static CursorCodec<String> text() {
        return of(cursor -> cursor, text -> text);
    }

    /** Cursors that are numbers, such as offsets or sequence numbers. */
    static CursorCodec<Long> number() {
        return of(String::valueOf, text -> {
            try {
                return Long.parseLong(text.strip());
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("Not a number cursor: '" + text + "'", e);
            }
        });
    }

    /** A codec from two functions. */
    static <C> CursorCodec<C> of(Function<C, String> encode, Function<String, C> decode) {
        Objects.requireNonNull(encode, "encode");
        Objects.requireNonNull(decode, "decode");
        return new CursorCodec<>() {
            @Override
            public String encode(C cursor) {
                return Objects.requireNonNull(encode.apply(Objects.requireNonNull(cursor, "cursor")), "encoded cursor");
            }

            @Override
            public C decode(String text) {
                return Objects.requireNonNull(decode.apply(Objects.requireNonNull(text, "text")), "decoded cursor");
            }
        };
    }
}
