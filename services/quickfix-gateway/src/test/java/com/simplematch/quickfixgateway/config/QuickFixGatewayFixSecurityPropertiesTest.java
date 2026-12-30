package com.simplematch.quickfixgateway.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

import com.simplematch.quickfixgateway.fix.FixClient;
import com.simplematch.quickfixgateway.fix.FixCounterparty;
import com.simplematch.quickfixgateway.fix.FixSessionAccess;
import com.simplematch.quickfixgateway.wal.DurableIntentStore;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;

class QuickFixGatewayFixSecurityPropertiesTest {
  @Test
  void bindsWhitelistedTlsVariablesWithoutDisclosingPasswords() {
    final String prefix = "simplematch.quickfix-gateway.fix-security.";
    final var source =
        new MapConfigurationPropertySource(
            Map.of(
                prefix + "key-store-password", "key-password",
                prefix + "trust-store-password", "trust-password"));
    final GatewayFixSecurityProperties properties =
        new Binder(source)
            .bind(
                "simplematch.quickfix-gateway.fix-security",
                Bindable.of(GatewayFixSecurityProperties.class))
            .get();

    assertThat(properties.quickfixVariables())
        .containsOnly(
            Map.entry("FIX_KEY_STORE_PASSWORD", "key-password"),
            Map.entry("FIX_TRUST_STORE_PASSWORD", "trust-password"));
    assertThat(properties.toString()).doesNotContain("key-password", "trust-password");
  }

  @Test
  void absentTlsPasswordsNormalizeToEmptyStrings() {
    final var properties = new GatewayFixSecurityProperties(null, null);
    assertThat(properties.quickfixVariables())
        .containsOnly(
            Map.entry("FIX_KEY_STORE_PASSWORD", ""), Map.entry("FIX_TRUST_STORE_PASSWORD", ""));
  }

  @Test
  void contradictoryClientOwnershipCannotConstructAdmissionPolicy() {
    final String account = "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c13";
    final String other = "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c14";
    final var first = new FixClient("firm", Set.of("1234"), Set.of(account));
    final var session =
        new FixCounterparty("FIX.4.4:XTAI->T123401", "trader", "password", "firm");
    final var store = mock(DurableIntentStore.class);
    assertThat(session.toString()).doesNotContain("trader", "password");
    assertThatThrownBy(() -> new FixSessionAccess(List.of(session, session), List.of(first), store))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("duplicate FIX counterparty session");
    for (var conflicting :
        List.of(
            new FixClient("other", Set.of("1234"), Set.of(other)),
            new FixClient("other", Set.of("5678"), Set.of(account)),
            new FixClient("firm", Set.of("5678"), Set.of(other)))) {
      assertThatThrownBy(
              () -> new FixSessionAccess(List.of(session), List.of(first, conflicting), store))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("Conflicting FIX Client ownership");
    }
    assertThatThrownBy(() -> new FixSessionAccess(List.of(session), List.of(), store))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("no consistent Client ownership");
    assertThatThrownBy(
            () ->
                new FixSessionAccess(
                    List.of(session),
                    List.of(new FixClient("firm", Set.of("5678"), Set.of(account))),
                    store))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("no consistent Client ownership");
  }
}
