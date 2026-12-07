package io.github.khopland.pgtasks.flow;

import java.util.Comparator;
import java.util.regex.Pattern;

/** Journal seqs: the place of a call in the code's order of calls, as text so branches can nest later ({@code 7.2.3}). */
final class Seqs {

    private static final Pattern DOT = Pattern.compile("\\.");

    /** Numeric order, part by part: {@code 2} before {@code 10}. */
    static final Comparator<String> ORDER = (left, right) -> {
        String[] a = DOT.split(left, -1);
        String[] b = DOT.split(right, -1);
        for (int i = 0; i < Math.min(a.length, b.length); i++) {
            int compared = Long.compare(Long.parseLong(a[i]), Long.parseLong(b[i]));
            if (compared != 0) {
                return compared;
            }
        }
        return Integer.compare(a.length, b.length);
    };

    private Seqs() {
    }
}
