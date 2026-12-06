package io.github.khopland.pgtasks.flow;

import java.io.PrintWriter;
import java.io.StringWriter;

/** Failures as stored: bounded, so a deep stack can't make a row too big. */
final class Errors {

    /** At most this many characters of a stored error. */
    static final int MAX = 8_000;

    private Errors() {
    }

    /** Class, message and stack trace, cut at {@link #MAX} characters. */
    static String describe(Throwable failure) {
        StringWriter text = new StringWriter();
        failure.printStackTrace(new PrintWriter(text));
        return cut(text.toString().strip());
    }

    static String cut(String text) {
        return text.length() <= MAX ? text : text.substring(0, MAX - 1) + "…";
    }
}
