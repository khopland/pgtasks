/** Standalone HTTP operator API and web dashboard for pgtasks over JDK HttpServer. */
module io.github.khopland.pgtasks.http {
    requires transitive io.github.khopland.pgtasks.engine;
    requires transitive jdk.httpserver;
    requires transitive tools.jackson.databind;
    requires org.jspecify;
    requires org.slf4j;

    exports io.github.khopland.pgtasks.http;
}
