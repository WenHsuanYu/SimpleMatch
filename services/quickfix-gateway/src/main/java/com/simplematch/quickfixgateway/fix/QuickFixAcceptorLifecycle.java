package com.simplematch.quickfixgateway.fix;

import com.simplematch.quickfixgateway.config.GatewayRuntime;
import com.simplematch.quickfixgateway.wal.FixSessionIdentity;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Iterator;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;
import org.jspecify.annotations.NonNull;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import quickfix.ConfigError;
import quickfix.FieldConvertError;
import quickfix.Session;
import quickfix.SessionID;
import quickfix.SessionSettings;
import quickfix.SocketAcceptor;
import quickfix.mina.ssl.SSLSupport;

/** Owns the QuickFIX/J acceptor lifecycle for one gateway runtime. */
public final class QuickFixAcceptorLifecycle implements SmartLifecycle {
  private static final Logger LOGGER = LoggerFactory.getLogger(QuickFixAcceptorLifecycle.class);

  private final QuickFixApplicationAdapter application;
  private final GatewayRuntime runtime;
  private final QuickFixAcceptorFactory acceptorFactory;
  private final Properties variables;
  private final Runnable beforeStart;

  private final AtomicBoolean running = new AtomicBoolean();
  private SocketAcceptor acceptor;

  /** Creates an acceptor lifecycle using JDBC-backed QuickFIX state and runtime paths. */
  public QuickFixAcceptorLifecycle(
      QuickFixApplicationAdapter application,
      GatewayRuntime runtime,
      QuickFixAcceptorFactory acceptorFactory) {
    this(builder(application, runtime, acceptorFactory));
  }

  private QuickFixAcceptorLifecycle(Builder builder) {
    this.application = builder.application;
    this.runtime = builder.runtime;
    this.acceptorFactory = builder.acceptorFactory;
    this.variables = new Properties();
    this.variables.putAll(builder.variables);
    this.beforeStart = builder.beforeStart;
  }

  /** Starts a builder with the required callback adapter, runtime paths, and acceptor factory. */
  public static Builder builder(
      QuickFixApplicationAdapter application,
      GatewayRuntime runtime,
      QuickFixAcceptorFactory acceptorFactory) {
    return new Builder(application, runtime, acceptorFactory);
  }

  /** Configures optional TLS password variables and pre-start hooks. */
  public static final class Builder {
    private final QuickFixApplicationAdapter application;
    private final GatewayRuntime runtime;
    private final QuickFixAcceptorFactory acceptorFactory;
    private Properties variables = new Properties();
    private Runnable beforeStart = () -> {};

    private Builder(
        QuickFixApplicationAdapter application,
        GatewayRuntime runtime,
        QuickFixAcceptorFactory acceptorFactory) {
      this.application = application;
      this.runtime = Objects.requireNonNull(runtime, "runtime");
      this.acceptorFactory = Objects.requireNonNull(acceptorFactory, "acceptorFactory");
    }

    /** Supplies whitelisted TLS password variables resolved in QuickFIX/J configuration. */
    public Builder variables(Properties variables) {
      final Properties copy = new Properties();
      copy.putAll(Objects.requireNonNull(variables, "variables"));
      this.variables = copy;
      return this;
    }

    /** Registers a hook executed after config validation and before opening the FIX socket. */
    public Builder beforeStart(Runnable beforeStart) {
      this.beforeStart = Objects.requireNonNull(beforeStart, "beforeStart");
      return this;
    }

    /** Creates the configured QuickFIX/J acceptor lifecycle. */
    public QuickFixAcceptorLifecycle build() {
      return new QuickFixAcceptorLifecycle(this);
    }
  }

  @Override
  public synchronized void start() {
    if (running.get()) {
      return;
    }

    try (InputStream inputStream = Files.newInputStream(runtime.quickfixConfigPath())) {
      final SessionSettings settings = new SessionSettings(inputStream, variables);
      validateSessionIdentities(settings);
      validateSecureTransport(settings);
      beforeStart.run();
      if (LOGGER.isInfoEnabled()) {
        LOGGER.info("Gateway starts the FIX acceptor. config={}", runtime.quickfixConfigPath());
      }

      final SocketAcceptor created = acceptorFactory.create(application, settings);
      acceptor = created;
      try {
        created.start();
      } catch (Exception startFailure) {
        acceptor = null;
        try {
          created.stop();
        } catch (RuntimeException stopFailure) {
          startFailure.addSuppressed(stopFailure);
        }
        throw startFailure;
      }
      running.set(true);
      if (LOGGER.isInfoEnabled()) {
        LOGGER.info(
            "Gateway started the FIX acceptor. env={} owner_id={} quickfix_cfg={} store=jdbc",
            runtime.env(),
            runtime.ownerId(),
            runtime.quickfixConfigPath());
      }
    } catch (Exception e) {
      throw new IllegalStateException("Gateway could not start the QuickFIX/J acceptor", e);
    }
  }

  /**
   * Prevents plaintext listeners, implicit trust-all TLS, and credential leaks from unknown peers.
   */
  private static void validateSecureTransport(SessionSettings settings)
      throws ConfigError, FieldConvertError {
    if (!settings.isSetting(Session.SETTING_LOG_MESSAGE_WHEN_SESSION_NOT_FOUND)
        || settings.getBool(Session.SETTING_LOG_MESSAGE_WHEN_SESSION_NOT_FOUND)) {
      throw new IllegalArgumentException(
          "Set LogMessageWhenSessionNotFound=N for unknown FIX sessions");
    }
    final Iterator<SessionID> sessions = settings.sectionIterator();
    while (sessions.hasNext()) {
      final SessionID session = sessions.next();
      if (!settings.isSetting(session, SSLSupport.SETTING_USE_SSL)
          || !settings.getBool(session, SSLSupport.SETTING_USE_SSL)
          || !SSLSupport.isNeedClientAuth(settings, session)) {
        throw new IllegalArgumentException("Set SocketUseSSL=Y. Set NeedClientAuth=Y for FIX");
      }
      requireTlsStore(settings, session, SSLSupport.SETTING_KEY_STORE_NAME);
      requireTlsSetting(settings, session, SSLSupport.SETTING_KEY_STORE_PWD);
      requireTlsStore(settings, session, SSLSupport.SETTING_TRUST_STORE_NAME);
      requireTlsSetting(settings, session, SSLSupport.SETTING_TRUST_STORE_PWD);
    }
  }

  private static void requireTlsStore(SessionSettings settings, SessionID session, String name)
      throws ConfigError {
    final String value = requireTlsSetting(settings, session, name);
    final Path path = Path.of(value);
    if (!Files.isRegularFile(path) || !Files.isReadable(path)) {
      throw new IllegalArgumentException("FIX " + name + " must name a readable regular file");
    }
  }

  private static String requireTlsSetting(SessionSettings settings, SessionID session, String name)
      throws ConfigError {
    final String value = settings.isSetting(session, name) ? settings.getString(session, name) : "";
    if (value.isBlank() || value.contains("${")) {
      throw new IllegalArgumentException("Provide a nonblank literal value for FIX " + name);
    }
    return value;
  }

  /** Checks the parsed, default-resolved identities before JDBC state or engine creation. */
  private static void validateSessionIdentities(SessionSettings settings) {
    final Iterator<SessionID> sessions = settings.sectionIterator();
    while (sessions.hasNext()) {
      FixSessionIdentity.requireAcceptorSession(sessions.next());
    }
  }

  @Override
  public synchronized void stop() {
    if (!running.get()) {
      return;
    }

    try {
      if (acceptor != null) {
        try {
          acceptor.stop();
        } finally {
          acceptor = null;
        }
      }
    } finally {
      running.set(false);
    }
    if (LOGGER.isInfoEnabled()) {
      LOGGER.info("Gateway stopped the FIX acceptor. owner_id={}", runtime.ownerId());
    }
  }

  @Override
  public void stop(@NonNull Runnable callback) {
    stop();
    callback.run();
  }

  @Override
  public boolean isRunning() {
    return running.get();
  }

  @Override
  public int getPhase() {
    return 100;
  }
}
