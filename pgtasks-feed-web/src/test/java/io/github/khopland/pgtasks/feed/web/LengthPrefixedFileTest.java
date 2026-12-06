package io.github.khopland.pgtasks.feed.web;

/** Length-prefixed records in a file passes the TCK. */
class LengthPrefixedFileTest extends LogSourceTck.InFile {

    @Override
    byte[] frame(String record) {
        return lengthPrefixed(record);
    }

    @Override
    Framing framing() {
        return Framing.lengthPrefixed();
    }
}
