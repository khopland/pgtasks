package io.github.khopland.pgtasks.feed.web;

/** An RSS 2.0 feed, served in pages that link to older ones, passes the TCK. */
class RssFeedTest extends WebFeedTck {

    @Override
    TestServer.Format format() {
        return TestServer.Format.RSS;
    }
}
