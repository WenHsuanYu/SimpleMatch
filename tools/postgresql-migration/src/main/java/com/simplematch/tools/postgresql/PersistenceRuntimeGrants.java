package com.simplematch.tools.postgresql;

import com.simplematch.tools.postgresql.PostgresMigration.Policy;
import com.simplematch.tools.postgresql.PostgresMigration.TableGrant;
import com.simplematch.tools.postgresql.PostgresMigration.TablePrivilege;
import java.util.List;
import java.util.Set;

/** Exact Persistence application grants, independent of schema ownership. */
public final class PersistenceRuntimeGrants {
  private static final Set<TablePrivilege> APPEND =
      Set.of(TablePrivilege.SELECT, TablePrivilege.INSERT);
  private static final Set<TablePrivilege> READ_WRITE =
      Set.of(TablePrivilege.SELECT, TablePrivilege.INSERT, TablePrivilege.UPDATE);
  private static final Policy CURRENT = new Policy(List.of(
      new TableGrant("matching_event_inbox", APPEND),
      new TableGrant("trades", APPEND),
      new TableGrant("order_fills", APPEND),
      new TableGrant("matching_order_projections", READ_WRITE),
      new TableGrant("matching_consumer_progress", READ_WRITE),
      new TableGrant("matching_consumer_quarantines", READ_WRITE)),
      List.of(), List.of());

  private PersistenceRuntimeGrants() {}

  /** Returns the least-privilege policy for the current Persistence schema. */
  public static Policy current() {
    return CURRENT;
  }
}
