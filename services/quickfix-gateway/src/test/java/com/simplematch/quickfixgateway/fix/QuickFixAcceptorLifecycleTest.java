package com.simplematch.quickfixgateway.fix;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

import com.simplematch.quickfixgateway.config.GatewayRuntime;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configurator;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import quickfix.SessionSettings;
import quickfix.SocketAcceptor;

/** Verifies configured FIX identities fit the Gateway-owned JDBC component columns. */
class QuickFixAcceptorLifecycleTest {
  @TempDir Path directory;

  @Test
  void startedAcceptorKeepsTheOriginalStructuredLogFieldsAndArgumentPositions() throws Exception {
    final AtomicReference<SessionSettings> loaded = new AtomicReference<>();
    final QuickFixAcceptorLifecycle lifecycle = lifecycle(settings(""), loaded);
    final Logger logger = (Logger) LogManager.getLogger(QuickFixAcceptorLifecycle.class);
    final List<LogEvent> events = new CopyOnWriteArrayList<>();
    final AbstractAppender appender =
        new AbstractAppender("test-capture", null, null, false, Property.EMPTY_ARRAY) {
          @Override
          public void append(LogEvent event) {
            events.add(event.toImmutable());
          }
        };
    appender.start();
    final Level previousLevel = logger.getLevel();
    Configurator.setLevel(logger.getName(), Level.ALL);
    logger.addAppender(appender);
    try {
      lifecycle.start();

      final LogEvent starting =
          events.stream()
              .filter(
                  event ->
                      event.getMessage().getParameters() != null
                          && event.getMessage().getParameters().length == 1
                          && event.getMessage().getParameters()[0] instanceof Path)
              .findFirst()
              .orElseThrow();
      final LogEvent started =
          events.stream()
              .filter(
                  event ->
                      event.getMessage().getFormattedMessage()
                          .contains("env=test owner_id=gateway-test quickfix_cfg="))
              .findFirst()
              .orElseThrow();
      assertThat(starting.getLevel()).isEqualTo(Level.INFO);
      assertThat(started.getLevel()).isEqualTo(Level.INFO);
      assertThat(started.getMessage().getFormattedMessage())
          .contains(
              "env=test owner_id=gateway-test quickfix_cfg="
                  + starting.getMessage().getParameters()[0]
                  + " store=jdbc");
      assertThat(started.getMessage().getParameters()).hasSize(3);
      assertThat(started.getMessage().getParameters()[0]).isEqualTo("test");
      assertThat(started.getMessage().getParameters()[1]).isEqualTo("gateway-test");
      assertThat(started.getMessage().getParameters()[2]).isInstanceOf(Path.class);
      assertThat(started.getMessage().getParameters()[2])
          .isEqualTo(starting.getMessage().getParameters()[0]);
      assertThat(Files.isRegularFile((Path) started.getMessage().getParameters()[2])).isTrue();
    } finally {
      lifecycle.stop();
      logger.removeAppender(appender);
      Configurator.setLevel(logger.getName(), previousLevel);
      appender.stop();
    }
  }

  @Test
  void refusesPlaintextBeforeConstructingTheAcceptor() throws Exception {
    final AtomicReference<SessionSettings> loaded = new AtomicReference<>();
    assertThatThrownBy(lifecycle(settings("SocketUseSSL=N"), loaded)::start)
        .hasRootCauseMessage("Set SocketUseSSL=Y. Set NeedClientAuth=Y for FIX");
    assertThat(loaded.get()).isNull();
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "SocketKeyStore",
        "SocketKeyStorePassword",
        "SocketTrustStore",
        "SocketTrustStorePassword"
      })
  void refusesMissingExplicitTlsMaterialBeforeConstructingTheAcceptor(String setting)
      throws Exception {
    final AtomicReference<SessionSettings> loaded = new AtomicReference<>();
    assertThatThrownBy(lifecycle(settings(setting + "="), loaded)::start)
        .hasRootCauseMessage("Provide a nonblank literal value for FIX " + setting);
    assertThat(loaded.get()).isNull();
  }

  @Test
  void refusesDisablingClientCertificateAuthenticationForAnIndividualSession() throws Exception {
    final AtomicReference<SessionSettings> loaded = new AtomicReference<>();
    assertThatThrownBy(lifecycle(settings("NeedClientAuth=N"), loaded)::start)
        .hasRootCauseMessage("Set SocketUseSSL=Y. Set NeedClientAuth=Y for FIX");
    assertThat(loaded.get()).isNull();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void refusesRawUnknownSessionLoggingWhetherEnabledOrImplicit(boolean explicit) throws Exception {
    final AtomicReference<SessionSettings> loaded = new AtomicReference<>();
    final String config =
        settings("")
            .replace(
                "LogMessageWhenSessionNotFound=N\n",
                explicit ? "LogMessageWhenSessionNotFound=Y\n" : "");
    assertThatThrownBy(lifecycle(config, loaded)::start)
        .hasRootCauseMessage("Set LogMessageWhenSessionNotFound=N for unknown FIX sessions");
    assertThat(loaded.get()).isNull();
  }

  @ParameterizedTest
  @ValueSource(strings = {"SocketKeyStore", "SocketTrustStore"})
  void nonexistentTlsStoresCannotFallBackToImplicitTrust(String setting) throws Exception {
    final AtomicReference<SessionSettings> loaded = new AtomicReference<>();
    assertThatThrownBy(
            lifecycle(settings(setting + "=" + directory.resolve("missing.p12")), loaded)::start)
        .hasRootCauseMessage("FIX " + setting + " must name a readable regular file");
    assertThat(loaded.get()).isNull();
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "BeginString=FIX.4.2", "SenderCompID=ROCO", "TargetCompID=T1234",
      "TargetCompID=T123401X", "TargetCompID=t123401", "TargetCompID=O123401",
      "SenderSubID=1234", "SenderLocationID=LOCAL", "TargetSubID=1234",
      "TargetLocationID=LOCAL", "SessionQualifier=PRIMARY"
  })
  void invalidConnectionIdentityFailsBeforeAcceptorCreation(String override) throws Exception {
    final AtomicReference<SessionSettings> loaded = new AtomicReference<>();
    assertThatThrownBy(lifecycle(settings(override), loaded)::start)
        .hasRootCauseMessage("Invalid seven-character FIX connection identity");
    assertThat(loaded.get()).isNull();
  }

  @Test
  void otcConnectionIdentityUsesItsAssignedExchangeCode() throws Exception {
    final AtomicReference<SessionSettings> loaded = new AtomicReference<>();
    final QuickFixAcceptorLifecycle lifecycle =
        lifecycle(settings("SenderCompID=ROCO\nTargetCompID=O001A01"), loaded);
    lifecycle.start();
    assertThat(loaded.get().sectionIterator().next().toString())
        .isEqualTo("FIX.4.4:ROCO->O001A01");
    lifecycle.stop();
  }

  @Test
  void shortCurrentSettingsAndEmptyOptionalComponentsRemainValid() throws Exception {
    final AtomicReference<SessionSettings> loaded = new AtomicReference<>();
    final QuickFixAcceptorLifecycle lifecycle = lifecycle(settings(""), loaded);
    lifecycle.start();
    assertThat(loaded.get().sectionIterator().next().getSenderSubID()).isEmpty();
    assertThat(loaded.get().sectionIterator().next().getSessionQualifier()).isEmpty();
    lifecycle.stop();
  }

  private QuickFixAcceptorLifecycle lifecycle(
      String config, AtomicReference<SessionSettings> loaded) throws Exception {
    final Path configPath = Files.createTempFile(directory, "quickfix-", ".cfg");
    Files.writeString(configPath, config);
    final GatewayRuntime runtime =
        new GatewayRuntime("test", configPath, "gateway-test");
    return new QuickFixAcceptorLifecycle(
        null,
        runtime,
        (application, settings) -> {
          loaded.set(settings);
          return mock(SocketAcceptor.class);
        });
  }

  private String settings(String override) throws IOException {
    final Path store = directory.resolve("tls-store.p12");
    Files.write(store, new byte[0]);
    return
        """
        [DEFAULT]
        BeginString=FIX.4.4
        SenderCompID=XTAI
        TargetCompID=T123401
            LogMessageWhenSessionNotFound=N
        SocketUseSSL=Y
        NeedClientAuth=Y
            SocketKeyStore=%1$s
        SocketKeyStorePassword=test-password
            SocketTrustStore=%1$s
        SocketTrustStorePassword=test-password
        [SESSION]
            %2$s
        """
            .formatted(store, override);
  }
}
