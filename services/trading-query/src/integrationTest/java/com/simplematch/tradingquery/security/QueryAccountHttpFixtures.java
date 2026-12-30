package com.simplematch.tradingquery.security;

import com.google.protobuf.InvalidProtocolBufferException;
import com.simplematch.proto.v1.EventMetadata;
import com.simplematch.proto.v1.account.AccountLifecycleEvent;
import com.simplematch.proto.v1.account.AccountLifecycleState;
import com.simplematch.tradingquery.runtime.ProjectionApplicationService;
import com.simplematch.tradingquery.store.ProjectionSource;
import com.simplematch.tradingquery.store.ValidatedAccountLifecycleEvent;
import java.util.UUID;

/** Keeps synthetic account identities stable across independent V1 and V2 HTTP policy contexts. */
final class QueryAccountHttpFixtures {
  static final QuerySecurityFixtures POLICY = new QuerySecurityFixtures();
  static final String X = POLICY.accountX();
  static final String Y = POLICY.accountY();

  private QueryAccountHttpFixtures() {}

  static void projectAccounts(ProjectionApplicationService projections) {
    projectAccount(projections, X, 1000, 0);
    projectAccount(projections, Y, 2000, 1);
  }

  static void projectAccount(
      ProjectionApplicationService projections, String accountId, long notional, long offset) {
    final AccountLifecycleEvent event = AccountLifecycleEvent.newBuilder()
        .setMetadata(EventMetadata.newBuilder()
        .setEventId(UUID.randomUUID().toString()).setCreatedAtUnixMs(1000)
            .setSourceService("account-service"))
        .setAccountId(accountId)
        .setOrderId(UUID.randomUUID().toString())
        .setState(AccountLifecycleState.ACCOUNT_LIFECYCLE_STATE_RESERVED)
        .setReservedNotionalUnits(notional)
        .build();
    try {
      projections.projectAccountLifecycle(
          ValidatedAccountLifecycleEvent.parse(event.toByteArray()),
          new ProjectionSource("account.lifecycle", 0, offset, 1000));
    } catch (InvalidProtocolBufferException impossible) {
      throw new AssertionError("Failed to parse serialized fixture event", impossible);
    }
  }
}
