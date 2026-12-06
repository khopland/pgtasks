/**
 * Web feeds for pgtasks: Atom, RSS and JSON Feed documents, Server-Sent Events, and logs of framed
 * records read from files or by HTTP range.
 */
module io.github.khopland.pgtasks.feed.web {
    requires transitive io.github.khopland.pgtasks.feed;
    requires transitive java.net.http;
    requires java.xml;
    requires tools.jackson.databind;
    requires org.jspecify;
    requires org.slf4j;

    exports io.github.khopland.pgtasks.feed.web;
}
