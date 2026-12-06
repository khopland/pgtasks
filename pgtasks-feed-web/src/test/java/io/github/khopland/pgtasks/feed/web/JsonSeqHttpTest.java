package io.github.khopland.pgtasks.feed.web;

/** A JSON Text Sequence read by HTTP range passes the TCK. */
class JsonSeqHttpTest extends LogSourceTck.OverHttp {

    @Override
    byte[] frame(String record) {
        return jsonSeq(record);
    }

    @Override
    Framing framing() {
        return Framing.jsonSeq();
    }
}
