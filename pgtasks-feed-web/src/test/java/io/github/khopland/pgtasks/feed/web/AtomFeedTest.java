package io.github.khopland.pgtasks.feed.web;

/** An Atom feed, served in pages that link to older ones, passes the TCK. */
class AtomFeedTest extends WebFeedTck {

    @Override
    TestServer.Format format() {
        return TestServer.Format.ATOM;
    }
}
