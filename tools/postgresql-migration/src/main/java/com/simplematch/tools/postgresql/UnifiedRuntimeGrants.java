package com.simplematch.tools.postgresql;

import com.simplematch.tools.postgresql.PostgresMigration.Policy;
import com.simplematch.tools.postgresql.PostgresMigration.TableGrant;
import com.simplematch.tools.postgresql.PostgresMigration.TablePrivilege;
import java.util.List;
import java.util.Set;

/** Unified source identity remains append-only for the ordinary runtime. */
public final class UnifiedRuntimeGrants {
  private static final Set<TablePrivilege> APPEND_ONLY =
      Set.of(TablePrivilege.SELECT, TablePrivilege.INSERT);
  private static final Set<TablePrivilege> ADVANCE =
      Set.of(TablePrivilege.SELECT, TablePrivilege.INSERT, TablePrivilege.UPDATE);
  private static final Set<TablePrivilege> READ_WRITE =
      Set.of(TablePrivilege.SELECT, TablePrivilege.INSERT, TablePrivilege.UPDATE,
          TablePrivilege.DELETE);
  private static final Policy CURRENT = new Policy(List.of(
      new TableGrant("unified_generation", APPEND_ONLY),
      new TableGrant("unified_partition_progress", ADVANCE),
      new TableGrant("unified_source_inbox", APPEND_ONLY),
      new TableGrant("unified_order_book_entries", READ_WRITE),
      new TableGrant("unified_instrument_latest", READ_WRITE)), List.of(), List.of());

  private UnifiedRuntimeGrants() {}

  /** Returns the exact ordinary runtime grants, excluding generation replacement. */
  public static Policy current() {
    return CURRENT;
  }
}
