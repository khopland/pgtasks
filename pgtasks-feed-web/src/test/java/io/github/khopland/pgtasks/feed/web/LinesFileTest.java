package io.github.khopland.pgtasks.feed.web;

/** NDJSON in a file passes the TCK. */
class LinesFileTest extends LogSourceTck.InFile {

    @Override
    byte[] frame(String record) {
        return line(record);
    }

    @Override
    Framing framing() {
        return Framing.lines();
    }
}
