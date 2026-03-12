package com.ecom.core.cqrs.application.service.event.handler;

import jakarta.annotation.Nonnull;

import java.util.List;

import com.ecom.core.cqrs.domain.Aggregate;
import com.ecom.core.cqrs.domain.event.Event;
import com.ecom.core.cqrs.domain.event.EventWithId;

public interface SyncEventHandler {

    public void handleEvents(List<EventWithId<Event>> events, Aggregate aggregate);

    @Nonnull
    public String getAggregateType();
}
