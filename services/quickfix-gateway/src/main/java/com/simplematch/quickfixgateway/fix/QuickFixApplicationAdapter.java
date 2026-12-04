package com.simplematch.quickfixgateway.fix;

import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import quickfix.Application;
import quickfix.DoNotSend;
import quickfix.FieldNotFound;
import quickfix.IncorrectDataFormat;
import quickfix.IncorrectTagValue;
import quickfix.Message;
import quickfix.RejectLogon;
import quickfix.SessionID;
import quickfix.UnsupportedMessageType;
import quickfix.field.MsgType;

/** Adapts QuickFIX/J application callbacks to the gateway's inbound order handler. */
public final class QuickFixApplicationAdapter implements Application {
  private static final Logger LOGGER = LoggerFactory.getLogger(QuickFixApplicationAdapter.class);

  private final InboundFixMessageHandler inboundFixMessageHandler;
  private final FixSessionOwnership sessionOwnership;
  private final String ownerId;
  private final FixSessionAccess sessionAccess;

  /** Creates a deny-by-default adapter without provisioned counterparties. */
  public QuickFixApplicationAdapter(InboundFixMessageHandler inboundFixMessageHandler) {
    this(inboundFixMessageHandler, new FixSessionOwnership(), "quickfix-gateway-test");
  }

  /** Creates a deny-by-default adapter with explicit process-local session ownership. */
  public QuickFixApplicationAdapter(
      InboundFixMessageHandler inboundFixMessageHandler,
      FixSessionOwnership sessionOwnership,
      String ownerId) {
    this(
        inboundFixMessageHandler,
        sessionOwnership,
        ownerId,
        new FixSessionAccess(List.of(), new OrderSessionRegistry()));
  }

  /**
   * Creates an adapter with explicit process ownership and authenticated counterparty policy.
   *
   * @param inboundFixMessageHandler validated order pipeline
   * @param sessionOwnership process-local ownership registry
   * @param ownerId stable process owner identity
   * @param sessionAccess provisioned counterparty authentication and account authorization
   */
  public QuickFixApplicationAdapter(
      InboundFixMessageHandler inboundFixMessageHandler,
      FixSessionOwnership sessionOwnership,
      String ownerId,
      FixSessionAccess sessionAccess) {
    this.inboundFixMessageHandler = inboundFixMessageHandler;
    this.sessionOwnership = sessionOwnership;
    this.ownerId = ownerId;
    this.sessionAccess = sessionAccess;
  }

  @Override
  public void onCreate(SessionID sessionId) {
    LOGGER.info("Gateway created a FIX session. session={}", sessionId);
  }

  @Override
  public void onLogon(SessionID sessionId) {
    if (!sessionAccess.logon(sessionId)) {
      LOGGER.warn("Gateway ignored FIX Logon without verified credentials. session={}", sessionId);
      return;
    }
    if (!sessionOwnership.tryClaim(sessionId, ownerId)) {
      sessionAccess.logout(sessionId);
      LOGGER.error(
          "Gateway rejected FIX Logon because another owner holds the session. session={}",
          sessionId);
      return;
    }
    LOGGER.info(
        "Gateway authenticated FIX Logon and claimed the session. session={} owner={}",
        sessionId,
        ownerId);
  }

  @Override
  public void onLogout(SessionID sessionId) {
    sessionAccess.logout(sessionId);
    sessionOwnership.release(sessionId, ownerId);
    LOGGER.info("Gateway ended the FIX session. session={}", sessionId);
  }

  @Override
  public void toAdmin(Message message, SessionID sessionId) {
    LOGGER.debug("Gateway prepares a FIX administrative message. session={}", sessionId);
  }

  @Override
  public void toApp(Message message, SessionID sessionId) throws DoNotSend {
    LOGGER.debug("Gateway prepares a FIX application message. session={}", sessionId);
  }

  @Override
  public void fromAdmin(Message message, SessionID sessionId)
      throws FieldNotFound, IncorrectDataFormat, IncorrectTagValue, RejectLogon {
    if (MsgType.LOGON.equals(message.getHeader().getString(MsgType.FIELD))) {
      sessionAccess.authenticate(message, sessionId);
    }
    LOGGER.debug("Gateway received a FIX administrative message. session={}", sessionId);
  }

  @Override
  public void fromApp(Message message, SessionID sessionId)
      throws FieldNotFound, IncorrectDataFormat, IncorrectTagValue, UnsupportedMessageType {
    if (!sessionOwnership.tryClaim(sessionId, ownerId)) {
      LOGGER.warn(
          "Gateway ignored a FIX application message from another session owner. session={}",
          sessionId);
      return;
    }
    sessionAccess.authorize(message, sessionId);
    LOGGER.info("Gateway received a FIX application message. session={}", sessionId);
    inboundFixMessageHandler.handle(message, sessionId);
  }
}
