package com.ecom.core.cqrs.application.service.event.txoutbox.writepriory;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import com.ecom.core.cqrs.application.service.event.handler.AsyncEventHandler;
import com.ecom.core.cqrs.application.service.event.txoutbox.EventSubscriptionProcessor;

import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

@Component
@ConditionalOnProperty(name = "event-sourcing.subscriptions", havingValue = "polling")
@RequiredArgsConstructor
@Slf4j
public class ScheduledEventSubscriptionProcessor {

    @Value("${event-sourcing.polling-subscriptions.batch-size}")
    private int batchSize;

    @Value("${db.schema}")
    private String schemaName;

    private final List<AsyncEventHandler> eventHandlers;
    private final EventSubscriptionProcessor eventSubscriptionProcessor;
    
    // Flag para controlar se a aplicação está pronta
    private final AtomicBoolean applicationReady = new AtomicBoolean(false);

    @EventListener(ApplicationReadyEvent.class)
    public void onApplicationReady() {
        log.debug("Application is ready, enabling scheduled event processing");
        applicationReady.set(true);
    }

    @Scheduled(fixedDelayString = "${event-sourcing.polling-subscriptions.polling-interval}", 
               initialDelayString = "${event-sourcing.polling-subscriptions.polling-initial-delay}")
    public void processNewEvents() {
        if (applicationReady.get()) {
            eventHandlers.forEach(this::processNewEvents);
        } else log.debug("Application not ready yet, skipping event processing");
    }

    private void processNewEvents(AsyncEventHandler eventHandler) {
        try {
            eventSubscriptionProcessor.processNewEvents(schemaName, eventHandler, this.batchSize);
        } catch (Exception e) {
            log.warn("Failed to handle new events for subscription {}", eventHandler.getSubscriptionName(), e);
        }
    }
}