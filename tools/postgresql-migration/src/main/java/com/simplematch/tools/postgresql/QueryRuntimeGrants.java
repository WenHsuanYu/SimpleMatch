package com.simplematch.tools.postgresql;

import com.simplematch.tools.postgresql.PostgresMigration.Policy;
import com.simplematch.tools.postgresql.PostgresMigration.TableGrant;
import com.simplematch.tools.postgresql.PostgresMigration.TablePrivilege;
import java.util.List;
import java.util.Set;

/** Query's reconstructible read-model permissions, independent of schema ownership. */
public final class QueryRuntimeGrants {
  private static final Set<TablePrivilege> REBUILDABLE_INBOX =
      Set.of(TablePrivilege.SELECT, TablePrivilege.INSERT, TablePrivilege.DELETE);
  private static final Set<TablePrivilege> READ_WRITE =
      Set.of(TablePrivilege.SELECT, TablePrivilege.INSERT, TablePrivilege.UPDATE,
          TablePrivilege.DELETE);
  private static final Policy CURRENT = new Policy(List.of(
      new TableGrant("projection_inbox", REBUILDABLE_INBOX),
      new TableGrant("projection_checkpoint", READ_WRITE),
      new TableGrant("order_read_model", READ_WRITE),
      new TableGrant("execution_read_model", READ_WRITE),
      new TableGrant("account_summary_read_model", READ_WRITE),
      new TableGrant("active_market_reference", READ_WRITE)), List.of(), List.of());

  private QueryRuntimeGrants() {}

  /** Returns the current exact Query Runtime grants, including authorized replay deletion. */
  public static Policy current() {
    return CURRENT;
  }
}
