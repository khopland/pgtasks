/** Daily outcome rollups and year-over-year comparisons, built on the engine's extension hooks and data. */
module io.github.khopland.pgtasks.rollup {
    requires transitive io.github.khopland.pgtasks.engine;
    requires org.jspecify;
    requires org.slf4j;

    exports io.github.khopland.pgtasks.rollup;
}
