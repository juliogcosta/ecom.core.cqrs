package com.ecom.core.cqrs.application.service;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import com.ecom.core.cqrs.adapter.outbound.repository.AggregateRepository;
import com.ecom.core.cqrs.adapter.outbound.repository.EventRepository;
import com.ecom.core.cqrs.domain.Aggregate;
import com.ecom.core.cqrs.domain.event.Event;
import com.ecom.core.cqrs.domain.event.EventWithId;
import com.ecom.core.cqrs.error.OptimisticConcurrencyControlException;
import com.ecom.core.cqrs.infrastructure.config.EventSourcingProperties;
import com.ecom.core.cqrs.infrastructure.config.EventSourcingProperties.SnapshottingProperties;
import jakarta.annotation.Nullable;
import lombok.NonNull;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Transactional
@Component
@RequiredArgsConstructor
@Slf4j
public class AggregateStore {

    private final AggregateRepository aggregateRepository;
    private final EventRepository eventRepository;
    private final AggregateFactory aggregateFactory;
    private final EventSourcingProperties properties;

    /**
     * O agregado é criado com duas de suas propriedades, apenas, na tabela
     * ES_AGGREGATE. Imediatamente a isso, esse mesmo agregado, é atualizado com as
     * demais propriedades, no caso dados de versão. Em seguida, o sistema recupera
     * informações de relativas ao uso de snapshots e, a partir dessas, recuperando
     * a lista de eventos ocorridos no agregado até o instante, os vinculará como
     * eventos/fatos ao agregado inserindo-os no banco de dados na tabela ES_EVENT.
     * 
     */
    public List<EventWithId<Event>> saveAggregate(String schemaName, Aggregate aggregate) {
        log.info("\n\n > saving aggregate {}", aggregate);
        
        String aggregateType = aggregate.getAggregateType();
        UUID aggregateId = aggregate.getAggregateId();
        this.aggregateRepository.createAggregateIfAbsent(schemaName, aggregateType, aggregateId);
        
        int expectedVersion = aggregate.getBaseVersion();
        int newVersion = aggregate.getVersion();
        if (!this.aggregateRepository.checkAndUpdateAggregateVersion(schemaName, aggregateId, expectedVersion,
                newVersion)) {
            log.warn("Optimistic concurrency control error in aggregate {} {}: "
                            + "actual version doesn't match expected version {}",
                    aggregateType, aggregateId, expectedVersion);
            throw new OptimisticConcurrencyControlException(expectedVersion);
        }
        
        log.info("\n\n > aggregate created!");
        
        SnapshottingProperties snapProperties = this.properties.getSnapshotting(aggregateType);
        List<Event> occurredEvents = aggregate.getOccurredEvents();
        log.info("\n\n > occurredEvents {}", occurredEvents);
        List<EventWithId<Event>> events = new ArrayList<>();
        for (Event occurredEvent : occurredEvents) {
            log.info("\n\n > appending event {} to aggregate of type {}", occurredEvent, aggregateType);
            EventWithId<Event> eventWithId = this.eventRepository.appendEvent(schemaName, occurredEvent);
            events.add(eventWithId);
            this.createAggregateSnapshot(schemaName, snapProperties, aggregate);
        }
        return events;
    }

    private void createAggregateSnapshot(String schemaName, SnapshottingProperties snapshotting, Aggregate aggregate) {
        if (snapshotting.enabled() && snapshotting.nthEvent() > 1
                && aggregate.getVersion() % snapshotting.nthEvent() == 0) {
            log.info("\n\n > reating {} aggregate {} version {} snapshot", 
            		aggregate.getAggregateType(),
                    aggregate.getAggregateId(),
                    aggregate.getVersion());
            this.aggregateRepository.createAggregateSnapshot(schemaName, aggregate);
        }
    }

    public Aggregate readAggregate(String schemaName, String aggregateType, UUID aggregateId) {
        return this.readAggregate(schemaName, aggregateType, aggregateId, null);
    }
    
    //@Cacheable(value = "aggregates", key = "#aggregateId + '_' + #version")
    public Aggregate readAggregate(String schemaName, @NonNull String aggregateType, @NonNull UUID aggregateId, final @Nullable Integer version) {
        log.info("\n\n > reading aggregate {} with id {}", aggregateType, aggregateId);
        SnapshottingProperties snapshotting = this.properties.getSnapshotting(aggregateType);
        Aggregate aggregate;
        if (snapshotting.enabled()) {
            aggregate = this.readAggregateFromSnapshot(schemaName, aggregateId, version).orElseGet(() -> {
                log.info("\n\n > aggregate {} snapshot not found", aggregateId);
                return this.readAggregateFromEvents(schemaName, aggregateType, aggregateId, version);
            });

        } else {
            aggregate = this.readAggregateFromEvents(schemaName, aggregateType, aggregateId, version);
        }
        log.info("\n\n > readed aggregate {}", aggregate);
        return aggregate;
    }

    private Optional<Aggregate> readAggregateFromSnapshot(String schemaName, UUID aggregateId,
            @Nullable Integer aggregateVersion) {
        return this.aggregateRepository.readAggregateSnapshot(schemaName, aggregateId, aggregateVersion)
                .map(aggregate -> {
                    int snapshotVersion = aggregate.getVersion();
                    log.debug("Read aggregate {} snapshot version {}", aggregateId, snapshotVersion);
                    if (aggregateVersion == null || snapshotVersion < aggregateVersion) {
                        var events = this.eventRepository
                                .readEvents(schemaName, aggregateId, snapshotVersion, aggregateVersion)
                                .stream().map(EventWithId::event).toList();
                        log.debug("Read {} events after version {} for aggregate {}", events.size(), snapshotVersion,
                                aggregateId);
                        aggregate.loadFromHistory(events);
                    }
                    return aggregate;
                });
    }

    private Aggregate readAggregateFromEvents(String schemaName, String aggregateType, UUID aggregateId,
            final @Nullable Integer aggregateVersion) {
        //log.info("\n\n >>> {}, {}, {}", schemaName, aggregateId, aggregateVersion);
        List<EventWithId<Event>> eventWithIds = this.eventRepository.readEvents(schemaName, aggregateId, null,
                aggregateVersion);
        /*
         * De cada EventWithId em cada eventWithIds recupera o Event e cria a events.
         * 
         * Isso é feito a fim de reconstruir o estado do agregado a partir da lista
         * de eventos (events).
         * 
         */
        List<Event> events = eventWithIds.stream().map(EventWithId::event).toList();
        log.info("\n\n > read {} events for aggregate {}", events.size(), aggregateId);
        Aggregate aggregate = this.aggregateFactory.newInstance(aggregateType, aggregateId);
        aggregate.loadFromHistory(events);
        return aggregate;
    }
}
