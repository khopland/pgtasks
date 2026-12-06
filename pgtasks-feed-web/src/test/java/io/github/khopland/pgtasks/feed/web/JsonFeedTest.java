package io.github.khopland.pgtasks.feed.web;

/** A JSON Feed, served in pages that link to older ones, passes the TCK. */
class JsonFeedTest extends WebFeedTck {

    @Override
    TestServer.Format format() {
        return TestServer.Format.JSON;
    }
}
