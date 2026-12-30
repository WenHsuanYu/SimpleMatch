package com.simplematch.contracts;

import io.grpc.stub.StreamObserver;

/** In-memory gRPC {@link StreamObserver} capture helper for unit and integration tests. */
public final class TestStreamObserver<T> implements StreamObserver<T> {
  private T value;
  private Throwable error;
  private boolean completed;

  @Override
  public void onNext(T value) {
    this.value = value;
  }

  @Override
  public void onError(Throwable throwable) {
    this.error = throwable;
  }

  @Override
  public void onCompleted() {
    this.completed = true;
  }

  /** Returns the last emitted value, or {@code null} if none was observed. */
  public T value() {
    return value;
  }

  /** Returns the observed error, or {@code null} if no error occurred. */
  public Throwable error() {
    return error;
  }

  /** Returns whether {@link #onCompleted()} was invoked. */
  public boolean completed() {
    return completed;
  }
}
