package com.simplematch.tradingquery.runtime;

import com.simplematch.tradingquery.model.QueryAccountCapacityView;
import com.simplematch.tradingquery.model.QueryAccountSummaryView;
import com.simplematch.tradingquery.model.QueryExecutionHistory;
import com.simplematch.tradingquery.model.QueryExecutionView;
import com.simplematch.tradingquery.model.QueryFreshness;
import com.simplematch.tradingquery.model.QueryOrderView;
import com.simplematch.tradingquery.security.QueryPrincipal;
import com.simplematch.tradingquery.store.ProjectionStore;
import java.time.LocalDate;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/** Owns Account authorization and short durable business-read snapshots without a cache path. */
public final class AuthorizedReadService {
  private static final int DEFAULT_READ_TRANSACTION_TIMEOUT_SECONDS = 5;
  private final ProjectionStore store;
  private final TransactionTemplate readSnapshot;
  private final LocalDate tradingDay;

  /** Creates the shared short repeatable-read boundary with the default read timeout. */
  public AuthorizedReadService(
      ProjectionStore store, PlatformTransactionManager transactionManager,
      LocalDate tradingDay) {
    this(store, transactionManager, tradingDay, DEFAULT_READ_TRANSACTION_TIMEOUT_SECONDS);
  }

  /** Creates the shared short repeatable-read boundary for Query-owned durable responses. */
  public AuthorizedReadService(
      ProjectionStore store, PlatformTransactionManager transactionManager,
      LocalDate tradingDay, int readTransactionTimeoutSeconds) {
    this.store = store;
    this.tradingDay = tradingDay;
    readSnapshot = new TransactionTemplate(transactionManager);
    readSnapshot.setReadOnly(true);
    readSnapshot.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    readSnapshot.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
    readSnapshot.setTimeout(readTransactionTimeoutSeconds);
  }

  /**
   * Reads reservation-related state only for an explicitly entitled principal.
   *
   * @param principal trusted identity and grants from the authenticated policy snapshot
   * @param accountId canonical requested account identity
   * @return the authorized projection, or an indistinguishable denied/missing result
   * @throws DataIntegrityViolationException if the projection returns a different account
   */
  public Optional<QueryReadResponse<QueryAccountSummaryView>> accountSummary(
      QueryPrincipal principal, UUID accountId) {
    if (!principal.accountGrants().contains(accountId)) {
      return Optional.empty();
    }
    final String canonicalAccountId = accountId.toString();
    return Objects.requireNonNull(
        readSnapshot.execute(
            status ->
                store.findAccountSummary(canonicalAccountId)
                    .map(summary -> authorizedSummary(canonicalAccountId, summary))));
  }

  /** Reads only source-owned capacity for the selected day and explicitly granted Account. */
  public Optional<QueryReadResponse<QueryAccountCapacityView>> accountCapacity(
      QueryPrincipal principal, UUID accountId) {
    if (!principal.accountGrants().contains(accountId)) {
      return Optional.empty();
    }
    if (tradingDay == null) {
      throw new DataIntegrityViolationException("Query trading day is not established");
    }
    return Objects.requireNonNull(readSnapshot.execute(status ->
        store.findAccountCapacity(accountId, tradingDay).map(capacity -> {
          if (!accountId.toString().equals(capacity.accountId())
              || !tradingDay.equals(capacity.tradingDay())) {
            throw new DataIntegrityViolationException("Query capacity identity mismatch");
          }
          return QueryReadResponse.fromProjection(capacity, store.freshness());
        })));
  }

  /**
   * Authorizes an Order using ownership and details from the same durable row and read snapshot.
   *
   * @param principal trusted identity and grants from the authenticated policy snapshot
   * @param orderId canonical requested Order identity
   * @return the authorized Order, or an indistinguishable denied/missing result
   * @throws DataIntegrityViolationException if the projection identities are inconsistent
   */
  public Optional<QueryReadResponse<QueryOrderView>> order(QueryPrincipal principal, UUID orderId) {
    final String canonicalOrderId = orderId.toString();
    return Objects.requireNonNull(
        readSnapshot.execute(
            status -> authorizedParent(principal, canonicalOrderId)
                .map(order -> QueryReadResponse.fromProjection(order, store.freshness()))));
  }

  /**
   * Reads executions only for an existing parent whose durable Account is explicitly granted.
   *
   * @param principal trusted identity and grants from the authenticated policy snapshot
   * @param orderId canonical requested parent Order identity
   * @return the authorized collection, or an indistinguishable denied/missing parent result
   * @throws DataIntegrityViolationException if any parent or execution identity is inconsistent
   */
  public Optional<QueryReadResponse<List<QueryExecutionView>>> executions(
      QueryPrincipal principal, UUID orderId) {
    final String canonicalOrderId = orderId.toString();
    return Objects.requireNonNull(
        readSnapshot.execute(
            status -> authorizedParent(principal, canonicalOrderId)
                .map(this::authorizedExecutions)));
  }

  /** Reads durable account-owned executions independently of their former parent orders. */
  public Optional<QueryReadResponse<List<QueryExecutionView>>> executionHistory(
      QueryPrincipal principal, UUID accountId, QueryExecutionHistory filter) {
    if (!principal.accountGrants().contains(accountId)) {
      return Optional.empty();
    }
    return Objects.requireNonNull(readSnapshot.execute(status -> {
      final var executions = store.executionHistory(accountId, filter);
      for (var execution : executions) {
        if (!accountId.toString().equals(execution.order().accountId())
            || execution.source().tradingDay() == null
            || execution.source().tradingDay().isBefore(filter.from())
            || execution.source().tradingDay().isAfter(filter.to())
            || (filter.instrument() != null
                && !filter.instrument().equals(execution.order().instrument()))
            || (filter.side() != null && !filter.side().name().equals(execution.order().side()))) {
          throw new DataIntegrityViolationException("Query execution history identity mismatch");
        }
      }
      return Optional.of(QueryReadResponse.fromProjection(List.copyOf(executions),
          store.freshness()));
    }));
  }

  /** Returns operational source checkpoints and gap/replay state from a read-only snapshot. */
  public QueryFreshness freshness() {
    return Objects.requireNonNull(readSnapshot.execute(status -> store.freshness()));
  }

  private QueryReadResponse<List<QueryExecutionView>> authorizedExecutions(QueryOrderView parent) {
    final List<QueryExecutionView> executions = store.findExecutions(parent.order().orderId());
    for (QueryExecutionView execution : executions) {
      if (!parent.order().orderId().equals(execution.order().orderId())
          || !parent.order().accountId().equals(execution.order().accountId())
          || !parent.source().tradingDay().equals(execution.source().tradingDay())) {
        throw new DataIntegrityViolationException(
            "Query execution does not match its parent Order ID or Account ID");
      }
    }
    return QueryReadResponse.fromProjection(List.copyOf(executions), store.freshness());
  }

  private Optional<QueryOrderView> authorizedParent(QueryPrincipal principal, String orderId) {
    if (tradingDay == null) {
      throw new DataIntegrityViolationException("Query trading day is not established");
    }
    return store.findOrder(orderId).flatMap(order -> authorizedOrder(principal, orderId, order));
  }

  private Optional<QueryOrderView> authorizedOrder(
      QueryPrincipal principal, String orderId, QueryOrderView order) {
    if (!orderId.equals(order.order().orderId())) {
      throw inconsistentOrderIdentity();
    }
    final UUID owner = trustedOrderOwner(order.order().accountId());
    if (!principal.accountGrants().contains(owner)) {
      return Optional.empty();
    }
    if (order.source().tradingDay() == null) {
      throw new DataIntegrityViolationException("Query order trading day is not established");
    }
    return tradingDay.equals(order.source().tradingDay()) ? Optional.of(order) : Optional.empty();
  }

  private static UUID trustedOrderOwner(String accountId) {
    if (accountId == null) {
      throw inconsistentOrderIdentity();
    }
    final UUID owner;
    try {
      owner = UUID.fromString(accountId);
    } catch (IllegalArgumentException malformed) {
      throw inconsistentOrderIdentity();
    }
    if (!owner.toString().equals(accountId)) {
      throw inconsistentOrderIdentity();
    }
    return owner;
  }

  private static DataIntegrityViolationException inconsistentOrderIdentity() {
    return new DataIntegrityViolationException(
        "Query Order ID does not match the request, or Account ID is not a canonical UUID");
  }

  private QueryReadResponse<QueryAccountSummaryView> authorizedSummary(
      String accountId, QueryAccountSummaryView summary) {
    if (!accountId.equals(summary.accountId())) {
      throw new DataIntegrityViolationException(
          "Query account projection Account ID does not match the request");
    }
    return QueryReadResponse.fromProjection(summary, store.freshness());
  }
}
