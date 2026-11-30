package com.simplematch.tools.postgresql;

import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

/** Validates the immutable authorization interface before any database connection is created. */
class PostgresMigrationPolicyTest {
  @Test
  void rejectsHistoryGrantAndAmbiguousOrExecutableObjectNames() {
    assertThrows(IllegalArgumentException.class, () -> new PostgresMigration.Policy(
        List.of(new PostgresMigration.TableGrant("flyway_schema_history",
            Set.of(PostgresMigration.TablePrivilege.SELECT))), List.of(), List.of()));
    assertThrows(IllegalArgumentException.class, () -> new PostgresMigration.TableGrant(
        "sample_event; DROP SCHEMA public", Set.of(PostgresMigration.TablePrivilege.SELECT)));
    assertThrows(IllegalArgumentException.class, () -> new PostgresMigration.FunctionGrant(
        "sample_marker(); DROP ROLE postgres"));
    assertThrows(IllegalArgumentException.class, () -> new PostgresMigration.SequenceGrant(
        "sample_sequence", Set.of()));
    assertThrows(IllegalArgumentException.class, () -> new PostgresMigration.Policy(
        List.of(new PostgresMigration.TableGrant("sample_event",
                Set.of(PostgresMigration.TablePrivilege.SELECT)),
            new PostgresMigration.TableGrant("sample_event",
                Set.of(PostgresMigration.TablePrivilege.INSERT))), List.of(), List.of()));
  }
}
