package com.example.orderpipeline.notification.processing;

import com.example.orderpipeline.notification.domain.Notification;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Stands in for an email/SMS provider: "sending" is a log line, written with the event's correlationId in
 * the logging context. The stored notifications row is the durable record that it happened.
 */
@Component
public class NotificationSender {

    private static final Logger log = LoggerFactory.getLogger(NotificationSender.class);

    public void send(Notification notification) {
        log.info("Notification {} for order {}: {}", notification.type(), notification.orderId(),
                notification.message());
    }
}
