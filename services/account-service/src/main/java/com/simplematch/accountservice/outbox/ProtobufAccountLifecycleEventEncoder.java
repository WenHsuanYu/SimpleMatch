package com.simplematch.accountservice.outbox;

import com.simplematch.accountservice.authority.AccountAmounts;
import com.simplematch.accountservice.authority.AccountLifecycleEventEncoder;
import com.simplematch.accountservice.authority.AccountLifecycleOutbox;
import com.simplematch.accountservice.authority.AccountLimit;
import com.simplematch.accountservice.authority.AccountReservation;
import com.simplematch.accountservice.config.AccountServiceProperties;
import com.simplematch.config.SimpleMatchUuids;
import com.simplematch.proto.v1.EventMetadata;
import com.simplematch.proto.v1.account.AccountCapacitySnapshot;
import com.simplematch.proto.v1.account.AccountLifecycleEvent;
import com.simplematch.proto.v1.account.AccountLifecycleState;
import java.util.UUID;
import org.springframework.stereotype.Component;

/** Serializes Account domain lifecycle events into Protobuf outbox payloads at the edge. */
@Component
public final class ProtobufAccountLifecycleEventEncoder implements AccountLifecycleEventEncoder {
  private static final String OUTBOX_TOPIC = "account.lifecycle";
  private static final String HEADERS_JSON = "{\"schema_version\":\"v2\"}";

  @Override
  public AccountLifecycleOutbox encodeReservation(
      AccountReservation reservation, String reasonCode, long createdAtUnixMs) {
    final UUID eventId = SimpleMatchUuids.uuidV7();
    final AccountLifecycleState state = switch (reservation.status()) {
      case RESERVATION_STATUS_ACCEPTED -> AccountLifecycleState.ACCOUNT_LIFECYCLE_STATE_RESERVED;
      case RESERVATION_STATUS_REJECTED -> AccountLifecycleState.ACCOUNT_LIFECYCLE_STATE_REJECTED;
      case RESERVATION_STATUS_RELEASED -> AccountLifecycleState.ACCOUNT_LIFECYCLE_STATE_RELEASED;
      case RESERVATION_STATUS_APPLIED -> AccountLifecycleState.ACCOUNT_LIFECYCLE_STATE_FILLED;
    };
    final AccountLifecycleEvent event =
        AccountLifecycleEvent.newBuilder()
            .setMetadata(
                EventMetadata.newBuilder()
                    .setEventId(eventId.toString())
                    .setCreatedAtUnixMs(createdAtUnixMs)
                    .setSourceService(AccountServiceProperties.SERVICE_NAME)
                    .build())
            .setOrderId(reservation.orderId())
            .setAccountId(reservation.accountId())
            .setState(state)
            .setReservedNotionalUnits(AccountAmounts.toFixedUnits(reservation.reservedNotional()))
            .setReservedQuantityShares(reservation.remainingQuantity())
            .setReasonCode(reasonCode)
            .setReasonDetail(reservation.reasonText())
            .build();
    return new AccountLifecycleOutbox(
        new AccountLifecycleOutbox.EventIdentity(eventId),
        new AccountLifecycleOutbox.Destination(OUTBOX_TOPIC, reservation.accountId()),
        new AccountLifecycleOutbox.Payload(
            event.toByteArray(),
            AccountLifecycleEvent.getDescriptor().getFullName(),
            HEADERS_JSON),
        new AccountLifecycleOutbox.AggregateReference(
            "account_reservation", reservation.requestId()),
        createdAtUnixMs);
  }

  @Override
  public AccountLifecycleOutbox encodeCapacity(AccountLimit limit) {
    final UUID eventId = SimpleMatchUuids.uuidV7();
    final AccountLifecycleEvent event =
        AccountLifecycleEvent.newBuilder()
            .setMetadata(
                EventMetadata.newBuilder()
                    .setEventId(eventId.toString())
                    .setCreatedAtUnixMs(limit.updatedAtUnixMs())
                    .setSourceService(AccountServiceProperties.SERVICE_NAME))
            .setAccountId(limit.accountId())
            .setCapacity(
                AccountCapacitySnapshot.newBuilder()
                    .setTradingDay(limit.tradingDay().toString())
                    .setRevision(limit.version())
                    .setApprovedNotional(limit.limitTotalNotional().toPlainString())
                    .setReservedNotional(limit.reservedNotional().toPlainString())
                    .setUtilizedNotional(limit.utilizedNotional().toPlainString())
                    .setAvailableNotional(limit.availableNotional().toPlainString()))
            .build();
    return new AccountLifecycleOutbox(
        new AccountLifecycleOutbox.EventIdentity(eventId),
        new AccountLifecycleOutbox.Destination(OUTBOX_TOPIC, limit.accountId()),
        new AccountLifecycleOutbox.Payload(
            event.toByteArray(),
            AccountLifecycleEvent.getDescriptor().getFullName(),
            HEADERS_JSON),
        new AccountLifecycleOutbox.AggregateReference(
            "account_limit", limit.accountId() + "/" + limit.tradingDay()),
        limit.updatedAtUnixMs());
  }
}
