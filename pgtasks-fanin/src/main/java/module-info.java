/** Event-driven fan-in barriers for task workflows, built on the engine's extension hooks and data. */
module io.github.khopland.pgtasks.fanin {
    requires transitive io.github.khopland.pgtasks.engine;
    requires org.jspecify;
    requires org.slf4j;

    exports io.github.khopland.pgtasks.fanin;
}
