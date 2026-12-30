package com.simplematch.tradingquery.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.proto.v1.EventMetadata;
import com.simplematch.proto.v1.account.AccountCapacitySnapshot;
import com.simplematch.proto.v1.account.AccountLifecycleEvent;
import com.simplematch.proto.v1.account.AccountLifecycleState;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.Locale;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ValidatedAccountLifecycleEventTest {
  private static final String ACCOUNT_ID = "0198a001-0000-7000-8000-0000000000aa";
  private static final String ORDER_ID = "0198a001-0000-7000-8000-000000000002";
  private static final String EVENT_ID = "0198a001-0000-7000-8000-000000000010";

  @ParameterizedTest
  @ValueSource(strings = {
    "", " ", "arbitrary-event", "1-1-1-1-1",
    "0198A001-0000-7000-8000-000000000010",
    "0198a001000070008000000000000010",
    "0198a001-0000-7000-8000-000000000010x",
    "0198a001-0000-7000-8000-000000000010\n",
    "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
  })
  void rejectsNoncanonicalAccountEventIdentity(String eventId) {
    final AccountLifecycleEvent malformed = reservationEvent().toBuilder()
        .setMetadata(reservationEvent().getMetadata().toBuilder().setEventId(eventId))
        .build();

    assertThatThrownBy(() -> ValidatedAccountLifecycleEvent.parse(malformed.toByteArray()))
        .isInstanceOf(IllegalArgumentException.class)
        .satisfies(failure ->
            assertThat(ValidatedAccountLifecycleEvent.isCapacityParseFailure(failure)).isFalse());
  }

  @Test
  void parsesValidCapacityEventAndPreParsesDomainFields() throws Exception {
    final ValidatedAccountLifecycleEvent validated =
        ValidatedAccountLifecycleEvent.parse(capacityEvent().toByteArray());

    assertThat(validated.isCapacity()).isTrue();
    assertThat(validated.matchesAccountId(ACCOUNT_ID)).isTrue();
    assertThat(validated.matchesAccountId("other")).isFalse();
    assertThat(validated.eventId()).isEqualTo(UUID.fromString(EVENT_ID));
    assertThat(validated.accountId()).isEqualTo(UUID.fromString(ACCOUNT_ID));
    assertThat(validated.capacity()).isEqualTo(
        new ValidatedAccountLifecycleEvent.Capacity(
            LocalDate.of(2026, 8, 11),
            0L,
            new ValidatedAccountLifecycleEvent.NotionalLimits(
                new BigDecimal("10000.0000"),
                new BigDecimal("1000.0000"),
                new BigDecimal("0.0000"),
                new BigDecimal("9000.0000")),
            200L));
  }

  @Test
  void rejectsCapacityEventsWithMixedReservationFieldsOrInvalidBounds() {
    final AccountLifecycleEvent base = capacityEvent();
    final AccountLifecycleEvent mixed = base.toBuilder().setReservedNotionalUnits(1L).build();
    final AccountLifecycleEvent badScale = base.toBuilder()
        .setCapacity(base.getCapacity().toBuilder().setReservedNotional("1000.00"))
        .build();
    final AccountLifecycleEvent badDate = base.toBuilder()
        .setCapacity(base.getCapacity().toBuilder().setTradingDay("2026-8-11"))
        .build();
    final AccountLifecycleEvent uppercaseAccount = base.toBuilder()
        .setAccountId(ACCOUNT_ID.toUpperCase(Locale.ROOT))
        .build();

    for (AccountLifecycleEvent invalid : new AccountLifecycleEvent[] {
      mixed, badScale, badDate, uppercaseAccount
    }) {
      assertThatThrownBy(() -> ValidatedAccountLifecycleEvent.parse(invalid.toByteArray()))
          .isInstanceOf(IllegalArgumentException.class)
          .satisfies(failure ->
              assertThat(ValidatedAccountLifecycleEvent.isCapacityParseFailure(failure)).isTrue());
    }
  }

  @Test
  void acceptsNonCapacityUppercaseAccountUuidAndDefensivelyCopiesSha256() throws Exception {
    final AccountLifecycleEvent event = reservationEvent().toBuilder()
        .setAccountId(ACCOUNT_ID.toUpperCase(Locale.ROOT))
        .build();
    final ValidatedAccountLifecycleEvent validated =
        ValidatedAccountLifecycleEvent.parse(event.toByteArray());

    assertThat(validated.isCapacity()).isFalse();
    assertThat(validated.capacity()).isNull();
    assertThat(validated.accountId()).isEqualTo(UUID.fromString(ACCOUNT_ID));
    final byte[] firstDigest = validated.payloadSha256();
    firstDigest[0] ^= (byte) 0xFF;
    assertThat(validated.payloadSha256()[0]).isNotEqualTo(firstDigest[0]);
  }

  private static AccountLifecycleEvent reservationEvent() {
    return AccountLifecycleEvent.newBuilder()
        .setMetadata(
            EventMetadata.newBuilder()
                .setEventId(EVENT_ID)
                .setCreatedAtUnixMs(200L)
                .setSourceService("account-service"))
        .setOrderId(ORDER_ID)
        .setAccountId(ACCOUNT_ID)
        .setState(AccountLifecycleState.ACCOUNT_LIFECYCLE_STATE_RESERVED)
        .setReservedNotionalUnits(1_000L)
        .build();
  }

  private static AccountLifecycleEvent capacityEvent() {
    return AccountLifecycleEvent.newBuilder()
        .setMetadata(
            EventMetadata.newBuilder()
                .setEventId(EVENT_ID)
                .setCreatedAtUnixMs(200L)
                .setSourceService("account-service"))
        .setAccountId(ACCOUNT_ID)
        .setCapacity(
            AccountCapacitySnapshot.newBuilder()
                .setTradingDay("2026-08-11")
                .setRevision(0)
                .setApprovedNotional("10000.0000")
                .setReservedNotional("1000.0000")
                .setUtilizedNotional("0.0000")
                .setAvailableNotional("9000.0000"))
        .build();
  }
}
