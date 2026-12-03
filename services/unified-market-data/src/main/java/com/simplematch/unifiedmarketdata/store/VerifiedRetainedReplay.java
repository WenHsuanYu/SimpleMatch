package com.simplematch.unifiedmarketdata.store;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.DigestInputStream;
import java.security.DigestOutputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.Optional;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;

/**
 * Owns a bounded temporary copy of a completely verified physical Kafka history.
 *
 * <p>The capture has no Kafka group and no PostgreSQL write transaction. Replay must take
 * place inside a caller-owned rollback-capable transaction: even a late spool integrity
 * failure must not leave committed effects. Closing removes only this capture's file.
 */
final class VerifiedRetainedReplay implements AutoCloseable {
  private static final int KEY_BYTES = 32;
  private static final int HEADER_BYTES = Integer.BYTES * 2 + Long.BYTES * 2 + KEY_BYTES;
  private final Path path;
  private final KafkaRetainedHistoryVerifier.History history;
  private final byte[] fingerprint;
  private final long recordCount;
  private final long encodedBytes;
  private final int maximumPayload;
  private boolean closed;

  private VerifiedRetainedReplay(Capture capture, KafkaRetainedHistoryVerifier.History history) {
    path = capture.path;
    this.history = history;
    fingerprint = capture.digest.digest();
    recordCount = capture.recordCount;
    encodedBytes = capture.bytes;
    maximumPayload = capture.maximumPayload;
  }

  JdbcPinnedSourceSnapshot original() {
    return history.original();
  }

  long recordCount() {
    return recordCount;
  }

  long encodedBytes() {
    return encodedBytes;
  }

  JdbcUnifiedSourceLedger.Checkpoint checkpoint(int partition) {
    return history.retained().get(partition);
  }

  @FunctionalInterface
  interface RecordConsumer {
    void accept(ConsumerRecord<byte[], byte[]> record) throws SQLException, IOException;
  }

  /** Replays exact original key, value, physical position and CreateTime; never commits or ACKs. */
  void replay(RecordConsumer consumer) throws SQLException, IOException {
    if (closed) {
      throw new IllegalStateException("Verified retained replay is closed");
    }
    final var digest = sha256();
    try (var input = new DataInputStream(new DigestInputStream(
        new BufferedInputStream(Files.newInputStream(path)), digest))) {
      for (long index = 0; index < recordCount; index++) {
        consumer.accept(readRecord(input));
      }
      if (input.read() != -1 || !Arrays.equals(fingerprint, digest.digest())) {
        throw new IOException("Verified retained replay fingerprint changed");
      }
    }
  }

  private ConsumerRecord<byte[], byte[]> readRecord(DataInputStream input) throws IOException {
    final int partition = input.readInt();
    final long offset = input.readLong();
    final long timestamp = input.readLong();
    final int length = input.readInt();
    if (partition < 0 || partition >= 5 || offset < 0 || timestamp < 0
        || length <= 0 || length > maximumPayload) {
      throw new IOException("Invalid verified retained replay record");
    }
    final byte[] key = new byte[KEY_BYTES];
    final byte[] value = new byte[length];
    input.readFully(key);
    input.readFully(value);
    return new ConsumerRecord<>("matching.events", partition, offset, timestamp,
        TimestampType.CREATE_TIME, key.length, value.length, key, value,
        new RecordHeaders(), Optional.empty());
  }

  @Override
  public void close() throws IOException {
    closed = true;
    Files.deleteIfExists(path);
  }

  /** Mutable only during verification; ownership transfers after the complete proof succeeds. */
  static final class Capture implements AutoCloseable {
    private final Path path;
    private final long maximumBytes;
    private final MessageDigest digest = sha256();
    private final DataOutputStream output;
    private long bytes;
    private long recordCount;
    private int maximumPayload;
    private boolean transferred;

    Capture(Path directory, long maximumBytes) throws IOException {
      if (maximumBytes <= 0) {
        throw new IllegalArgumentException("Retained replay requires a positive byte budget");
      }
      this.maximumBytes = maximumBytes;
      path = Files.createTempFile(directory, "unified-retained-", ".bin");
      try {
        output = new DataOutputStream(new DigestOutputStream(
            new BufferedOutputStream(Files.newOutputStream(path)), digest));
      } catch (IOException | RuntimeException | Error failure) {
        deleteAfterFailure(failure);
        throw failure;
      }
    }

    void append(ConsumerRecord<byte[], byte[]> record) {
      requireRecord(record);
      final long size = HEADER_BYTES + (long) record.value().length;
      if (size > maximumBytes - bytes) {
        throw new IllegalStateException("Retained replay byte budget exceeded");
      }
      try {
        output.writeInt(record.partition());
        output.writeLong(record.offset());
        output.writeLong(record.timestamp());
        output.writeInt(record.value().length);
        output.write(record.key());
        output.write(record.value());
      } catch (IOException failure) {
        throw new UncheckedIOException("Cannot capture retained Kafka history", failure);
      }
      bytes += size;
      recordCount++;
      maximumPayload = Math.max(maximumPayload, record.value().length);
    }

    private static void requireRecord(ConsumerRecord<byte[], byte[]> record) {
      if (record.timestampType() != TimestampType.CREATE_TIME || record.timestamp() < 0
          || record.key() == null || record.key().length != KEY_BYTES
          || record.value() == null || record.value().length == 0) {
        throw new IllegalStateException(
            "Retained replay requires exact Kafka CreateTime and bytes");
      }
    }

    VerifiedRetainedReplay complete(KafkaRetainedHistoryVerifier.History history)
        throws IOException {
      output.close();
      final var replay = new VerifiedRetainedReplay(this, history);
      transferred = true;
      return replay;
    }

    @Override
    public void close() throws IOException {
      if (!transferred) {
        try {
          output.close();
        } catch (IOException | RuntimeException | Error failure) {
          deleteAfterFailure(failure);
          throw failure;
        }
        Files.deleteIfExists(path);
      }
    }

    private void deleteAfterFailure(Throwable failure) {
      try {
        Files.deleteIfExists(path);
      } catch (IOException | RuntimeException cleanup) {
        failure.addSuppressed(cleanup);
      }
    }
  }

  private static MessageDigest sha256() {
    try {
      return MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException unavailable) {
      throw new IllegalStateException("Retained replay requires SHA-256", unavailable);
    }
  }
}
