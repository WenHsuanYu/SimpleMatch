package com.simplematch.tools.postgresql;

import com.simplematch.tools.postgresql.PostgresMigration.FunctionGrant;
import com.simplematch.tools.postgresql.PostgresMigration.Policy;
import com.simplematch.tools.postgresql.PostgresMigration.TableGrant;
import com.simplematch.tools.postgresql.PostgresMigration.TablePrivilege;
import java.util.List;
import java.util.Set;

/** The production authorization policy for the current Risk schema. */
public final class RiskRuntimeGrants {
  private static final Policy CURRENT = new Policy(List.of(
      new TableGrant("outbox", Set.of(TablePrivilege.SELECT, TablePrivilege.INSERT)),
      new TableGrant("admission_journal",
          Set.of(TablePrivilege.SELECT, TablePrivilege.INSERT, TablePrivilege.UPDATE)),
      new TableGrant("cdc_delivery_observation",
          Set.of(TablePrivilege.SELECT, TablePrivilege.INSERT)),
      new TableGrant("cdc_delivery_lag", Set.of(TablePrivilege.SELECT, TablePrivilege.UPDATE)),
      new TableGrant("local_resilience_marker",
          Set.of(TablePrivilege.SELECT, TablePrivilege.INSERT))),
      List.of(), List.of(new FunctionGrant("cdc_outbox_envelope_sha256(risk_service.outbox)")));

  private RiskRuntimeGrants() {}

  /** Returns the exact privileges authorized after the Risk owner's fresh V1 migration. */
  public static Policy current() {
    return CURRENT;
  }
}
