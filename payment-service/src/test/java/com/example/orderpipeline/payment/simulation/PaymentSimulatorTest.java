package com.example.orderpipeline.payment.simulation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class PaymentSimulatorTest {

    private static PaymentSimulator simulator(double failureRate, double randomValue) {
        return new PaymentSimulator(new PaymentProperties(failureRate), () -> randomValue);
    }

    @Test
    void zeroFailureRateAlwaysApproves() {
        assertThat(simulator(0.0, 0.0).approves()).isTrue();
        assertThat(simulator(0.0, 0.999).approves()).isTrue();
    }

    @Test
    void fullFailureRateAlwaysDeclines() {
        assertThat(simulator(1.0, 0.0).approves()).isFalse();
        assertThat(simulator(1.0, 0.999).approves()).isFalse();
    }

    @Test
    void randomValueBelowTheFailureRateDeclinesAndAtOrAboveApproves() {
        assertThat(simulator(0.3, 0.29).approves()).isFalse();
        assertThat(simulator(0.3, 0.30).approves()).isTrue();
    }

    @Test
    void failureRateOutsideZeroToOneIsRejectedAtStartup() {
        assertThatThrownBy(() -> new PaymentProperties(-0.1)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new PaymentProperties(1.1)).isInstanceOf(IllegalArgumentException.class);
    }
}
