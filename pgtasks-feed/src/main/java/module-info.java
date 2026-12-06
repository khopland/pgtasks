/** Feeds read across the cluster: one reader per partition at a time, its cursor moved in the commit that pushes what it read. */
module io.github.khopland.pgtasks.feed {
    requires transitive io.github.khopland.pgtasks.engine;
    requires org.jspecify;
    requires org.slf4j;

    exports io.github.khopland.pgtasks.feed;
    exports io.github.khopland.pgtasks.feed.source;
}
