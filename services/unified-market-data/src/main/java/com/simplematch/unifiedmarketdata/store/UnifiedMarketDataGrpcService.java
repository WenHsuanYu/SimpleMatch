package com.simplematch.unifiedmarketdata.store;

import com.simplematch.contracts.marketdata.runtime.v1.MarketDataServiceGrpc;
import com.simplematch.contracts.marketdata.runtime.v1.MarketDataSnapshot;
import com.simplematch.contracts.marketdata.runtime.v1.SubscribeMarketDataRequest;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.util.HashSet;
import java.util.Objects;

/** Existing complete-Snapshot gRPC wire contract with a bounded Unified subscription module. */
public final class UnifiedMarketDataGrpcService
    extends MarketDataServiceGrpc.MarketDataServiceImplBase {
  private final UnifiedSnapshotSubscriptions subscriptions;

  UnifiedMarketDataGrpcService(UnifiedSnapshotSubscriptions subscriptions) {
    this.subscriptions = Objects.requireNonNull(subscriptions, "subscriptions");
  }

  @Override
  public void subscribeMarketDataSnapshots(
      SubscribeMarketDataRequest request, StreamObserver<MarketDataSnapshot> responseObserver) {
    final UnifiedSnapshotSubscriptions.Subscription subscription;
    try {
      subscription = subscriptions.subscribe(
          new HashSet<>(request.getSymbolsList()), responseObserver);
    } catch (IllegalArgumentException invalid) {
      responseObserver.onError(Status.INVALID_ARGUMENT
          .withDescription(invalid.getMessage()).asRuntimeException());
      return;
    } catch (IllegalStateException full) {
      responseObserver.onError(Status.RESOURCE_EXHAUSTED
          .withDescription(full.getMessage()).asRuntimeException());
      return;
    }
    Context.current().addListener(ignored -> subscription.close(), Runnable::run);
  }
}
