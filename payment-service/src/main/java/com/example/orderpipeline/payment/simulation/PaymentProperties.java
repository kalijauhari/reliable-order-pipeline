package com.example.orderpipeline.payment.simulation;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties(prefix = "pipeline.payment")
public record PaymentProperties(@DefaultValue("0.2") double failureRate) {

    public PaymentProperties {
        if (failureRate < 0 || failureRate > 1) {
            throw new IllegalArgumentException("pipeline.payment.failure-rate must be between 0 and 1, was " + failureRate);
        }
    }
}
