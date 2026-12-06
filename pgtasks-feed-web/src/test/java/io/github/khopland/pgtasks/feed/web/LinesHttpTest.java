package io.github.khopland.pgtasks.feed.web;

/** NDJSON read by HTTP range passes the TCK. */
class LinesHttpTest extends LogSourceTck.OverHttp {

    @Override
    byte[] frame(String record) {
        return line(record);
    }

    @Override
    Framing framing() {
        return Framing.lines();
    }
}
