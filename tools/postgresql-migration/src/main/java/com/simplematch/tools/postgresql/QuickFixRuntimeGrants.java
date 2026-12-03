package com.simplematch.tools.postgresql;

import com.simplematch.tools.postgresql.PostgresMigration.Policy;
import com.simplematch.tools.postgresql.PostgresMigration.SequenceGrant;
import com.simplematch.tools.postgresql.PostgresMigration.SequencePrivilege;
import com.simplematch.tools.postgresql.PostgresMigration.TableGrant;
import com.simplematch.tools.postgresql.PostgresMigration.TablePrivilege;
import java.util.List;
import java.util.Set;

/** Gateway's durable delivery, QuickFIX/J session and audit permissions. */
public final class QuickFixRuntimeGrants {
  private static final Set<TablePrivilege> READ_WRITE =
      Set.of(TablePrivilege.SELECT, TablePrivilege.INSERT, TablePrivilege.UPDATE);
  private static final Set<TablePrivilege> SESSION_STORE =
      Set.of(TablePrivilege.SELECT, TablePrivilege.INSERT, TablePrivilege.UPDATE,
          TablePrivilege.DELETE);
  private static final Set<TablePrivilege> INSERT_ONLY = Set.of(TablePrivilege.INSERT);
  private static final Policy CURRENT = new Policy(List.of(
      new TableGrant("matching_event_inbox", Set.of(TablePrivilege.SELECT, TablePrivilege.INSERT)),
      new TableGrant("fix_delivery_intents", READ_WRITE),
      new TableGrant("matching_consumer_progress", READ_WRITE),
      new TableGrant("matching_consumer_quarantines", READ_WRITE),
      new TableGrant("gateway_operation_audit", INSERT_ONLY),
      new TableGrant("sessions", SESSION_STORE),
      // QuickFIX/J can repeat a message write before its sender sequence has advanced.
      new TableGrant("messages", SESSION_STORE),
      new TableGrant("event_log", INSERT_ONLY),
      new TableGrant("messages_log", INSERT_ONLY)), List.of(
        new SequenceGrant("event_log_sequence", Set.of(SequencePrivilege.USAGE)),
        new SequenceGrant("messages_log_sequence", Set.of(SequencePrivilege.USAGE))), List.of());

  private QuickFixRuntimeGrants() {}

  /** Returns the current Runtime policy, including interrupted FIX message persistence recovery. */
  public static Policy current() {
    return CURRENT;
  }
}
