package com.example.orderpipeline.order.domain;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class OrderStatusTest {

    static Stream<Arguments> transitions() {
        return Stream.of(
                arguments(OrderStatus.CREATED, OrderStatus.PAID, true),
                arguments(OrderStatus.CREATED, OrderStatus.PAYMENT_FAILED, true),
                arguments(OrderStatus.CREATED, OrderStatus.CREATED, false),
                arguments(OrderStatus.PAID, OrderStatus.PAID, false),
                arguments(OrderStatus.PAID, OrderStatus.PAYMENT_FAILED, false),
                arguments(OrderStatus.PAID, OrderStatus.CREATED, false),
                arguments(OrderStatus.PAYMENT_FAILED, OrderStatus.PAID, false),
                arguments(OrderStatus.PAYMENT_FAILED, OrderStatus.PAYMENT_FAILED, false),
                arguments(OrderStatus.PAYMENT_FAILED, OrderStatus.CREATED, false));
    }

    @ParameterizedTest(name = "{0} -> {1} allowed: {2}")
    @MethodSource("transitions")
    void onlyCreatedOrdersCanMoveToAPaymentOutcome(OrderStatus from, OrderStatus to, boolean allowed) {
        assertThat(from.canTransitionTo(to)).isEqualTo(allowed);
    }
}
