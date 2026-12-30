package com.simplematch.riskservice.grpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.simplematch.contracts.TestStreamObserver;
import com.simplematch.marketreference.MarketReferenceArtifactValidator;
import com.simplematch.marketreference.VerifiedMarketReferenceArtifact;
import com.simplematch.proto.v1.risk.CloseTradingSessionRequest;
import com.simplematch.proto.v1.risk.CloseTradingSessionResponse;
import com.simplematch.riskservice.admission.MatchingBarrierOutboxFactory;
import com.simplematch.riskservice.admission.TradingSessionBarrierService;
import com.simplematch.riskservice.outbox.OutboxRecord;
import com.simplematch.riskservice.outbox.OutboxRepository;
import io.grpc.Status;
import java.io.IOException;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.SimpleTransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;

class GrpcTradingSessionServiceTest {
  @Test
  void repeatedCloseRequestsCompleteSuccessfully() {
    final RecordingOutboxRepository outbox = new RecordingOutboxRepository();
    final GrpcTradingSessionService service = service(outbox);
    final CloseTradingSessionRequest request = closeRequest("2026-08-11-regular");

    final TestStreamObserver<CloseTradingSessionResponse> first = new TestStreamObserver<>();
    service.closeTradingSession(request, first);
    final TestStreamObserver<CloseTradingSessionResponse> repeated = new TestStreamObserver<>();
    service.closeTradingSession(request, repeated);

    assertThat(first.completed()).isTrue();
    assertThat(first.error()).isNull();
    assertThat(repeated.completed()).isTrue();
    assertThat(repeated.error()).isNull();
    assertThat(outbox.eventIds()).hasSize(5);
  }

  @Test
  void rejectsTradingSessionThatDoesNotMatchTheVerifiedArtifactDay() {
    final GrpcTradingSessionService service = service(new RecordingOutboxRepository());
    final TestStreamObserver<CloseTradingSessionResponse> observer = new TestStreamObserver<>();

    service.closeTradingSession(closeRequest("2026-08-12-regular"), observer);

    assertThat(observer.completed()).isFalse();
    assertThat(Status.fromThrowable(observer.error()).getCode())
        .isEqualTo(Status.Code.INVALID_ARGUMENT);
  }

  @Test
  void reportsPersistenceAvailabilityFailureAsUnavailable() {
    final GrpcTradingSessionService service = service(new UnavailableOutboxRepository());
    final TestStreamObserver<CloseTradingSessionResponse> observer = new TestStreamObserver<>();

    service.closeTradingSession(closeRequest("2026-08-11-regular"), observer);

    assertThat(observer.completed()).isFalse();
    assertThat(Status.fromThrowable(observer.error()).getCode()).isEqualTo(Status.Code.UNAVAILABLE);
  }

  @Test
  void reportsPersistenceIntegrityFailureAsInternal() {
    final GrpcTradingSessionService service = service(new InvalidOutboxRepository());
    final TestStreamObserver<CloseTradingSessionResponse> observer = new TestStreamObserver<>();

    service.closeTradingSession(closeRequest("2026-08-11-regular"), observer);

    assertThat(observer.completed()).isFalse();
    assertThat(Status.fromThrowable(observer.error()).getCode()).isEqualTo(Status.Code.INTERNAL);
  }

  @Test
  void reportsPendingAdmissionsAsRetryableUnavailable() {
    final MatchingBarrierOutboxFactory factory =
        new MatchingBarrierOutboxFactory(
            "matching.commands",
            artifact(),
            "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            Clock.fixed(Instant.ofEpochMilli(100L), ZoneOffset.UTC));
    final var transactions = mock(PlatformTransactionManager.class);
    when(transactions.getTransaction(any())).thenReturn(new SimpleTransactionStatus());
    final var service =
        new GrpcTradingSessionService(
            new TradingSessionBarrierService(
                factory,
                new RecordingOutboxRepository(),
                () -> true,
                new TransactionTemplate(transactions)));
    final TestStreamObserver<CloseTradingSessionResponse> observer = new TestStreamObserver<>();

    service.closeTradingSession(closeRequest("2026-08-11-regular"), observer);

    assertThat(observer.completed()).isFalse();
    assertThat(Status.fromThrowable(observer.error()).getCode()).isEqualTo(Status.Code.UNAVAILABLE);
  }

  @Test
  void reportsUnexpectedRuntimeFailureAsInternal() {
    final GrpcTradingSessionService service = service(new BrokenOutboxRepository());
    final TestStreamObserver<CloseTradingSessionResponse> observer = new TestStreamObserver<>();

    service.closeTradingSession(closeRequest("2026-08-11-regular"), observer);

    assertThat(observer.completed()).isFalse();
    assertThat(Status.fromThrowable(observer.error()).getCode()).isEqualTo(Status.Code.INTERNAL);
  }

  private static CloseTradingSessionRequest closeRequest(String tradingSessionId) {
    return CloseTradingSessionRequest.newBuilder().setTradingSessionId(tradingSessionId).build();
  }

  private static GrpcTradingSessionService service(OutboxRepository outbox) {
    final MatchingBarrierOutboxFactory factory =
        new MatchingBarrierOutboxFactory(
            "matching.commands",
            artifact(),
            "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            Clock.fixed(Instant.ofEpochMilli(100L), ZoneOffset.UTC));
    final var transactions = mock(PlatformTransactionManager.class);
    when(transactions.getTransaction(any())).thenReturn(new SimpleTransactionStatus());
    final TradingSessionBarrierService barriers =
        new TradingSessionBarrierService(
            factory,
            outbox,
            () -> false,
            new TransactionTemplate(transactions));
    return new GrpcTradingSessionService(barriers);
  }

  private static VerifiedMarketReferenceArtifact artifact() {
    try {
      return new MarketReferenceArtifactValidator()
          .verifyStartup(
              resource("/market-reference/market_reference_local.json"),
              LocalDate.of(2026, 8, 11));
    } catch (IOException failure) {
      throw new IllegalStateException(failure);
    }
  }

  private static byte[] resource(String path) throws IOException {
    try (var stream = GrpcTradingSessionServiceTest.class.getResourceAsStream(path)) {
      if (stream == null) {
        throw new IOException("missing test resource: " + path);
      }
      return stream.readAllBytes();
    }
  }

  private static final class RecordingOutboxRepository implements OutboxRepository {
    private final Set<String> eventIds = new HashSet<>();

    @Override
    public void insert(OutboxRecord record) {
      eventIds.add(record.eventInfo().eventId());
    }

    @Override
    public boolean insertIfAbsent(OutboxRecord record) {
      return eventIds.add(record.eventInfo().eventId());
    }

    @Override
    public int countExisting(List<UUID> commandIds) {
      int count = 0;
      for (UUID id : commandIds) {
        if (eventIds.contains(id.toString())) {
          count++;
        }
      }
      return count;
    }

    @Override
    public void lockSessionGate(boolean exclusive) {}

    Set<String> eventIds() {
      return Set.copyOf(eventIds);
    }
  }

  private static final class UnavailableOutboxRepository implements OutboxRepository {
    @Override
    public void insert(OutboxRecord record) {
      throw unavailable();
    }

    @Override
    public boolean insertIfAbsent(OutboxRecord record) {
      throw unavailable();
    }

    @Override
    public int countExisting(List<UUID> commandIds) {
      throw unavailable();
    }

    @Override
    public void lockSessionGate(boolean exclusive) {}

    private DataAccessResourceFailureException unavailable() {
      return new DataAccessResourceFailureException("database unavailable");
    }
  }

  private static final class InvalidOutboxRepository implements OutboxRepository {
    @Override
    public void insert(OutboxRecord record) {
      throw invalid();
    }

    @Override
    public boolean insertIfAbsent(OutboxRecord record) {
      throw invalid();
    }

    @Override
    public int countExisting(List<UUID> commandIds) {
      throw invalid();
    }

    @Override
    public void lockSessionGate(boolean exclusive) {}

    private DataIntegrityViolationException invalid() {
      return new DataIntegrityViolationException("invalid outbox row");
    }
  }

  private static final class BrokenOutboxRepository implements OutboxRepository {
    @Override
    public void insert(OutboxRecord record) {
      throw broken();
    }

    @Override
    public boolean insertIfAbsent(OutboxRecord record) {
      throw broken();
    }

    @Override
    public int countExisting(List<UUID> commandIds) {
      throw broken();
    }

    @Override
    public void lockSessionGate(boolean exclusive) {}

    private IllegalStateException broken() {
      return new IllegalStateException("unexpected implementation failure");
    }
  }
}
