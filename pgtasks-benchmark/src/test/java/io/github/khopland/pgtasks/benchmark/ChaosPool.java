package io.github.khopland.pgtasks.benchmark;

import java.io.PrintWriter;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLTransientConnectionException;
import java.util.logging.Logger;
import javax.sql.DataSource;

import com.zaxxer.hikari.HikariDataSource;

/**
 * One node's pool with switches for trouble. Cut refuses connections and terminates the
 * node's backends, like a partition or a dead process; frozen blocks new connections, like a
 * paused one.
 */
final class ChaosPool implements DataSource, AutoCloseable {
    private enum Mode { NORMAL, CUT, FROZEN }

    private final HikariDataSource pool;
    private final String name;
    private final DataSource admin;
    private final Object gate = new Object();
    private volatile Mode mode = Mode.NORMAL;

    ChaosPool(HikariDataSource pool, String name, DataSource admin) {
        this.pool = pool;
        this.name = name;
        this.admin = admin;
    }

    boolean healthy() {
        return mode == Mode.NORMAL && !pool.isClosed();
    }

    @Override
    public Connection getConnection() throws SQLException {
        while (true) {
            switch (mode) {
                case NORMAL -> {
                    return pool.getConnection();
                }
                case CUT -> throw new SQLTransientConnectionException("The network to the database is cut for " + name);
                case FROZEN -> {
                    synchronized (gate) {
                        while (mode == Mode.FROZEN) {
                            try {
                                gate.wait();
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                throw new SQLTransientConnectionException("Interrupted while frozen", e);
                            }
                        }
                    }
                }
            }
        }
    }

    void cut() {
        mode = Mode.CUT;
        terminate();
    }

    void freeze() {
        mode = Mode.FROZEN;
    }

    void restore() {
        synchronized (gate) {
            mode = Mode.NORMAL;
            gate.notifyAll();
        }
    }

    void terminate() {
        try (Connection connection = admin.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                 "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = ?")) {
            statement.setString(1, name);
            statement.executeQuery().close();
        } catch (SQLException e) {
            throw new IllegalStateException("Could not terminate the backends of " + name, e);
        }
    }

    @Override
    public void close() {
        restore();
        pool.close();
    }

    @Override
    public Connection getConnection(String username, String password) throws SQLException {
        throw new SQLFeatureNotSupportedException();
    }

    @Override
    public PrintWriter getLogWriter() {
        return null;
    }

    @Override
    public void setLogWriter(PrintWriter out) {
    }

    @Override
    public void setLoginTimeout(int seconds) {
    }

    @Override
    public int getLoginTimeout() {
        return 0;
    }

    @Override
    public Logger getParentLogger() throws SQLFeatureNotSupportedException {
        throw new SQLFeatureNotSupportedException();
    }

    @Override
    public <T> T unwrap(Class<T> type) throws SQLException {
        throw new SQLException("Not a wrapper");
    }

    @Override
    public boolean isWrapperFor(Class<?> type) {
        return false;
    }
}
