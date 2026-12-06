package io.github.khopland.pgtasks.feed.web;

/** A JSON Text Sequence in a file passes the TCK. */
class JsonSeqFileTest extends LogSourceTck.InFile {

    @Override
    byte[] frame(String record) {
        return jsonSeq(record);
    }

    @Override
    Framing framing() {
        return Framing.jsonSeq();
    }
}
