package com.simplematch.unifiedmarketdata.store;

import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.micrometer.core.instrument.binder.grpc.MetricCollectingServerInterceptor;
import io.micrometer.core.instrument.binder.system.UptimeMetrics;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.propagation.ContextPropagators;
import io.opentelemetry.exporter.otlp.http.trace.OtlpHttpSpanExporter;
import io.opentelemetry.instrumentation.grpc.v1_6.GrpcTelemetry;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.resources.Resource;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.SpanLimits;
import io.opentelemetry.sdk.trace.export.BatchSpanProcessor;
import io.opentelemetry.sdk.trace.export.SpanExporter;
import io.prometheus.metrics.exporter.httpserver.HTTPServer;
import java.io.IOException;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/** Owns optional diagnostics without participating in source admission or delivery. */
final class UnifiedRuntimeTelemetry implements AutoCloseable {
  private static final System.Logger LOG =
      System.getLogger(UnifiedRuntimeTelemetry.class.getName());
  private PrometheusMeterRegistry registry;
  private HTTPServer http;
  private SdkTracerProvider tracer;
  private GrpcTelemetry grpc;
  private final Object closeLock = new Object();
  private boolean closed;

  private UnifiedRuntimeTelemetry() {}

  static UnifiedRuntimeTelemetry open(Map<String, String> environment) {
    final var telemetry = new UnifiedRuntimeTelemetry();
    final String port = environment.get("SIMPLEMATCH_UMD_METRICS_PORT");
    if (port != null) {
      try {
        telemetry.startMetrics(Integer.parseInt(port));
      } catch (RuntimeException failure) {
        warn("metrics configuration", failure);
      }
    }
    final String endpoint = environment.get("SIMPLEMATCH_UMD_OTLP_ENDPOINT");
    if (endpoint != null) {
      try {
        telemetry.startTracing(OtlpHttpSpanExporter.builder().setEndpoint(endpoint)
            .setTimeout(Duration.ofSeconds(1)).setConnectTimeout(Duration.ofMillis(200)).build());
      } catch (RuntimeException failure) {
        warn("trace configuration", failure);
      }
    }
    return telemetry;
  }

  static UnifiedRuntimeTelemetry open(int port, SpanExporter exporter) {
    final var telemetry = new UnifiedRuntimeTelemetry();
    telemetry.startMetrics(port);
    telemetry.startTracing(exporter);
    return telemetry;
  }

  private void startMetrics(int port) {
    final var candidate = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
    try {
      new UptimeMetrics().bindTo(candidate);
      http = HTTPServer.builder().port(port).registry(candidate.getPrometheusRegistry())
          .buildAndStart();
      registry = candidate;
    } catch (IOException | RuntimeException failure) {
      closeRegistry(candidate);
      warn("metrics startup", failure);
    }
  }

  private void startTracing(SpanExporter exporter) {
    try {
      tracer = SdkTracerProvider.builder()
          .setResource(Resource.getDefault().merge(Resource.create(Attributes.of(
              AttributeKey.stringKey("service.name"), "unified-market-data"))))
          .setSpanLimits(SpanLimits.builder().setMaxNumberOfAttributes(32)
              .setMaxAttributeValueLength(64).build())
          .addSpanProcessor(BatchSpanProcessor.builder(exporter).setMaxQueueSize(128)
              .setMaxExportBatchSize(32).setScheduleDelay(Duration.ofMillis(500))
              .setExporterTimeout(Duration.ofSeconds(1)).build())
          .build();
      grpc = GrpcTelemetry.create(OpenTelemetrySdk.builder().setTracerProvider(tracer)
          .setPropagators(ContextPropagators.create(W3CTraceContextPropagator.getInstance()))
          .build());
    } catch (RuntimeException failure) {
      if (tracer != null) {
        stopTracing();
        tracer = null;
      } else {
        try {
          exporter.shutdown();
        } catch (RuntimeException cleanup) {
          warn("exporter shutdown", cleanup);
        }
      }
      warn("trace startup", failure);
    }
  }

  void instrument(NettyServerBuilder builder) {
    if (registry != null) {
      try {
        builder.intercept(new MetricCollectingServerInterceptor(registry));
      } catch (RuntimeException failure) {
        warn("metrics interceptor", failure);
      }
    }
    if (grpc != null) {
      try {
        builder.intercept(grpc.createServerInterceptor());
      } catch (RuntimeException failure) {
        warn("trace interceptor", failure);
      }
    }
  }

  int metricsPort() {
    return http == null ? -1 : http.getPort();
  }

  private static void warn(String operation, Exception failure) {
    LOG.log(System.Logger.Level.WARNING, "UMD telemetry {0} failed: {1}",
        operation, failure.getClass().getSimpleName());
  }

  private void stopTracing() {
    try {
      if (!tracer.shutdown().join(2, TimeUnit.SECONDS).isSuccess()) {
        LOG.log(System.Logger.Level.WARNING, "UMD telemetry trace shutdown incomplete");
      }
    } catch (RuntimeException failure) {
      warn("trace shutdown", failure);
    }
  }

  private static void closeRegistry(PrometheusMeterRegistry registry) {
    try {
      registry.close();
    } catch (RuntimeException failure) {
      warn("registry shutdown", failure);
    }
  }

  @Override
  public void close() {
    synchronized (closeLock) {
      if (!closed) {
        closed = true;
        closeOwnedResources();
      }
    }
  }

  private void closeOwnedResources() {
    if (http != null) {
      try {
        http.close();
      } catch (RuntimeException failure) {
        warn("metrics shutdown", failure);
      }
    }
    if (registry != null) {
      closeRegistry(registry);
    }
    if (tracer != null) {
      stopTracing();
    }
  }
}
