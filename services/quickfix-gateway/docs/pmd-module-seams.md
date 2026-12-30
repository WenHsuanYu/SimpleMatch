# FIX Gateway PMD module seams

The FIX Gateway does not use PMD design suppressions. Its complexity is held behind the following
cohesive modules while its external protocol behavior remains stable.

- `InboundFixMessageHandler` is the single public ingress seam and depends only on
  `NewOrderFixMessageHandler` and `CancelOrderFixMessageHandler`. The new-order path deepens
  preparation, durable-intent-before-Risk admission, accepted response, and rejection rendering behind
  `NewOrderCommandPreparer`, `NewOrderDurableAdmission`, `AcceptedNewOrderResponder`, and
  `NewOrderRejectionResponder`.
- `FixMessageMapper` is the stable outbound rendering seam. Its execution-report and cancel-reject
  implementations share `FixWireValues` for FIX 4.4 normalization.
- `OrderSessionState` holds immutable session correlation and current FIX order status.
  The registry uses only the committed canonical order identity, without rederivation or a
  FIX-facing reverse index. Cancel correlation remains in PostgreSQL durable intent and the
  delivery context.
- The gateway configuration is separated into runtime, integration, lifecycle, and ingress wiring
  modules. `QuickFixGatewayIngressConfiguration` owns concrete FIX path composition so the
  dispatcher does not carry transport, persistence, or risk dependencies.

These seams preserve FIX 4.4 field values, Gateway session ownership, the current v2 durable
Gateway transactional intent storage, and the production Risk v2 admission contract. The retired Risk v1
command adapter and its compatibility publication path are not current Gateway boundaries.
Matching's separately versioned runtime command and event wire contracts remain unchanged.
Golden-message tests and QuickFIX certification remain the behavioral test owners for future
refactoring; historical results do not certify an unreviewed source revision.
