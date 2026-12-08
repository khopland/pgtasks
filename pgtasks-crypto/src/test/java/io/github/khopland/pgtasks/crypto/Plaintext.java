package io.github.khopland.pgtasks.crypto;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

import io.github.khopland.pgtasks.postgres.PostgresTaskStore;
import io.github.khopland.pgtasks.spi.TaskStore;

/** Reads every row of every table in the store's schema as text: where a value stored in clear would show. */
final class Plaintext {

    private Plaintext() {
    }

    /** The rows, as {@code table: row}, that contain the text anywhere. */
    static List<String> rowsContaining(TaskStore store, String text) throws Exception {
        PostgresTaskStore postgres = (PostgresTaskStore) store;
        List<String> found = new ArrayList<>();
        try (Connection connection = postgres.dataSource().getConnection(); Statement statement = connection.createStatement()) {
            List<String> tables = new ArrayList<>();
            try (ResultSet rows = statement.executeQuery("SELECT table_name FROM information_schema.tables WHERE table_schema = '"
                + postgres.schema() + "' AND table_type = 'BASE TABLE'")) {
                while (rows.next()) {
                    tables.add(rows.getString(1));
                }
            }
            for (String table : tables) {
                try (ResultSet rows = statement.executeQuery("SELECT t::text FROM " + postgres.schema() + "." + table + " t")) {
                    while (rows.next()) {
                        String row = rows.getString(1);
                        if (row.contains(text)) {
                            found.add(table + ": " + row);
                        }
                    }
                }
            }
            if (tables.isEmpty()) {
                throw new AssertionError("No tables in schema " + postgres.schema());
            }
        }
        return found;
    }
}
