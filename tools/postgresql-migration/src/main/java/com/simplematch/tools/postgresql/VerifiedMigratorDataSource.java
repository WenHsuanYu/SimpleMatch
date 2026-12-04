package com.simplematch.tools.postgresql;

import com.simplematch.tools.postgresql.PostgresBootstrap.RunOwnership;
import com.simplematch.tools.postgresql.PostgresMigration.Owner;
import java.io.PrintWriter;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.Objects;
import java.util.logging.Logger;
import javax.sql.DataSource;

/** Revalidates every Flyway connection; a mutable provider cannot swap in an administrator. */
final class VerifiedMigratorDataSource implements DataSource {
  private final DataSource delegate;
  private final Owner owner;
  private final RunOwnership ownership;

  VerifiedMigratorDataSource(
      final DataSource delegate, final Owner owner, final RunOwnership ownership) {
    this.delegate = Objects.requireNonNull(delegate);
    this.owner = Objects.requireNonNull(owner);
    this.ownership = Objects.requireNonNull(ownership);
  }

  @Override
  public Connection getConnection() throws SQLException {
    final Connection connection = delegate.getConnection();
    try {
      MigrationSchemaGuard.verifyRoleIdentity(connection,
          owner.migratorRole(), owner.schema(), ownership, true);
      MigrationSchemaGuard.verifyRoleBoundaries(connection, owner);
      return connection;
    } catch (SQLException | RuntimeException exception) {
      try {
        connection.close();
      } catch (SQLException closeFailure) {
        exception.addSuppressed(closeFailure);
      }
      throw exception;
    }
  }

  @Override
  public Connection getConnection(final String username, final String password)
      throws SQLException {
    throw new SQLFeatureNotSupportedException("Explicit credential override is prohibited");
  }

  @Override
  public PrintWriter getLogWriter() throws SQLException {
    return delegate.getLogWriter();
  }

  @Override
  public void setLogWriter(final PrintWriter writer) throws SQLException {
    throw new SQLFeatureNotSupportedException("Migration JDBC logging is prohibited");
  }

  @Override
  public void setLoginTimeout(final int seconds) throws SQLException {
    delegate.setLoginTimeout(seconds);
  }

  @Override
  public int getLoginTimeout() throws SQLException {
    return delegate.getLoginTimeout();
  }

  @Override
  public Logger getParentLogger() throws SQLFeatureNotSupportedException {
    return delegate.getParentLogger();
  }

  @Override
  public <T> T unwrap(final Class<T> type) throws SQLException {
    throw new SQLFeatureNotSupportedException("Migration connection unwrap is prohibited");
  }

  @Override
  public boolean isWrapperFor(final Class<?> type) {
    return false;
  }
}
