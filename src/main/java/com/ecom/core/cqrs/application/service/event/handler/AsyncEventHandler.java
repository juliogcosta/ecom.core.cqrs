package com.ecom.core.cqrs.application.service.event.handler;

import com.ecom.core.cqrs.domain.event.Event;
import com.ecom.core.cqrs.domain.event.EventWithId;
import jakarta.annotation.Nonnull;

public interface AsyncEventHandler {

    public void handleEvent(EventWithId<Event> event);

    @Nonnull
    public String getAggregateType();

    default String getSubscriptionName() {
        return getClass().getName();
    }
}
