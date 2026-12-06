package io.github.khopland.pgtasks.benchmark;

import java.sql.SQLException;
import java.util.List;

import io.github.khopland.pgtasks.Ordering;

/** A storage design under test: bulk setup in SQL, then claim and complete as workers do. */
interface Design {

    /** @param fence what the claim's completion is fenced by: the store's claim number, or a design's attempt */
    record Claimed(long id, int fence) {
    }

    String name();

    void create() throws Exception;

    /** Finished tasks in the topic, spread over 200,000 identifiers, created over the past H seconds. */
    void history(long rows) throws SQLException;

    /** Dead-lettered tasks with distinct identifiers. */
    void deadLetters(int rows) throws SQLException;

    /** Ready tasks; task i (from 1) gets identifier prefix + ((first + i) % identifiers). */
    void ready(int rows, String prefix, long first, int identifiers) throws SQLException;

    List<Claimed> claim(int node, Ordering ordering, int limit) throws SQLException;

    void complete(int node, List<Claimed> claimed) throws SQLException;

    /** Deletes the oldest finished tasks, as retention does. Returns how many it deleted. */
    int purgeOldest(int rows) throws SQLException;

    /** The design's tables, schema-qualified, for reporting their sizes and vacuum activity. */
    List<String> tables();

    /** Bytes used by the design's tables and indexes. */
    long bytes() throws SQLException;

    void vacuum() throws SQLException;

    /** Refreshes the planner statistics of the tables claims read, as autovacuum would now. */
    void analyze() throws SQLException;
}
