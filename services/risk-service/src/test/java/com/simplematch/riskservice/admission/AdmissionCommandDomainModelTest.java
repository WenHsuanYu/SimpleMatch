package com.simplematch.riskservice.admission;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class AdmissionCommandDomainModelTest {
  @DisplayName("Admission failures render a stable code and detail")
  @Test
  void formatsAdmissionFailure() {
    final AdmissionValidationException exception =
        new AdmissionValidationException(AdmissionFailure.invalidInstrument("symbol is required"));

    assertThat(exception.getMessage()).isEqualTo("INVALID_INSTRUMENT: symbol is required");
    assertThat(exception.reasonCode()).isEqualTo("INVALID_INSTRUMENT");
  }

  @DisplayName("Admission quantities reject invalid state before persistence")
  @Test
  void rejectsInvalidQuantity() {
    assertThatThrownBy(() -> new AdmissionOrder.Quantity(0))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("quantity must be positive");
  }
}
