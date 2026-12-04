package com.simplematch.accountservice;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.accountservice.authority.AccountAuthorityLifecycleWriter;
import com.simplematch.accountservice.authority.AccountAuthorityReader;
import com.simplematch.accountservice.authority.AccountOutboxRepository;
import com.simplematch.accountservice.grpc.AccountReservationV2GrpcService;
import com.simplematch.accountservice.reservation.AccountReservationApplicationService;
import com.simplematch.accountservice.store.JdbcAccountAuthorityLifecycleWriter;
import com.simplematch.accountservice.store.JdbcAccountAuthorityReader;
import com.simplematch.accountservice.store.JdbcAccountOutboxRepository;
import java.time.Clock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.springframework.jdbc.core.JdbcTemplate;

class RequiredConstructorNullContractTest {

  @ParameterizedTest
  @NullSource
  void rejectsNullRequiredDependenciesAtConstruction(Object missing) {
    assertThatThrownBy(() ->
            new AccountReservationV2GrpcService((AccountReservationApplicationService) missing))
        .isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() ->
            new AccountReservationApplicationService(
                (AccountAuthorityReader) missing, (AccountAuthorityLifecycleWriter) missing,
                (AccountOutboxRepository) missing, (Clock) missing))
        .isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> new JdbcAccountAuthorityReader((JdbcTemplate) missing))
        .isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> new JdbcAccountAuthorityLifecycleWriter((JdbcTemplate) missing))
        .isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> new JdbcAccountOutboxRepository((JdbcTemplate) missing))
        .isInstanceOf(NullPointerException.class);
  }
}
