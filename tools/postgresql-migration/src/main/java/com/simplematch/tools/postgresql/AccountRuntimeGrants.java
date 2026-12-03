package com.simplematch.tools.postgresql;

import com.simplematch.tools.postgresql.PostgresMigration.Policy;
import com.simplematch.tools.postgresql.PostgresMigration.TableGrant;
import com.simplematch.tools.postgresql.PostgresMigration.TablePrivilege;
import java.util.List;
import java.util.Set;

/** Exact Account application authority, independent of the schema migrator and CDC login. */
public final class AccountRuntimeGrants {
  private static final Set<TablePrivilege> READ_WRITE =
      Set.of(TablePrivilege.SELECT, TablePrivilege.INSERT, TablePrivilege.UPDATE);
  private static final Set<TablePrivilege> APPEND =
      Set.of(TablePrivilege.SELECT, TablePrivilege.INSERT);
  private static final Policy CURRENT = new Policy(List.of(
      new TableGrant("account_limits", READ_WRITE),
      new TableGrant("account_positions", READ_WRITE),
      new TableGrant("account_reservations", READ_WRITE),
      new TableGrant("reservation_request_locks", READ_WRITE),
      new TableGrant("outbox", APPEND),
      new TableGrant("inbox", Set.of(TablePrivilege.INSERT)),
      new TableGrant("consumer_quarantines", READ_WRITE),
      new TableGrant("matching_event_inbox", APPEND),
      new TableGrant("matching_event_consumer_progress", READ_WRITE),
      new TableGrant("matching_event_consumer_quarantines", READ_WRITE)),
      List.of(), List.of());

  private AccountRuntimeGrants() {}

  /** Grants only the operations used by Account's authority and final-event writers. */
  public static Policy current() {
    return CURRENT;
  }
}
