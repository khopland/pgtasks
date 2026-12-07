/**
 * Durable workflows: plain Java whose steps are journaled in the database, so a run survives
 * crashes and deploys and continues where it stopped, on any node. Incubating.
 */
module io.github.khopland.pgtasks.flow {
    requires transitive io.github.khopland.pgtasks.engine;
    requires static io.github.khopland.pgtasks.postgres;
    requires static io.github.khopland.pgtasks.memory;
    requires java.sql;
    requires org.jspecify;
    requires org.slf4j;

    exports io.github.khopland.pgtasks.flow;
    opens io.github.khopland.pgtasks.flow.db;

    provides io.github.khopland.pgtasks.spi.StoreCapability with io.github.khopland.pgtasks.flow.FlowStores;
}
