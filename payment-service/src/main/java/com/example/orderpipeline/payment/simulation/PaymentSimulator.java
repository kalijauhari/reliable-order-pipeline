package com.example.orderpipeline.payment.simulation;

import java.util.concurrent.ThreadLocalRandom;
import java.util.function.DoubleSupplier;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/** Stands in for a real payment gateway: declines a configurable fraction of payments at random. */
@Component
public class PaymentSimulator {

    public static final String DECLINE_REASON = "Simulated payment decline";

    private final double failureRate;
    private final DoubleSupplier random;

    @Autowired
    public PaymentSimulator(PaymentProperties properties) {
        this(properties, () -> ThreadLocalRandom.current().nextDouble());
    }

    /** The random source is injectable so tests can force an outcome. */
    PaymentSimulator(PaymentProperties properties, DoubleSupplier random) {
        this.failureRate = properties.failureRate();
        this.random = random;
    }

    public boolean approves() {
        // nextDouble() is in [0, 1): a rate of 0 never declines and a rate of 1 always does.
        return random.getAsDouble() >= failureRate;
    }
}
