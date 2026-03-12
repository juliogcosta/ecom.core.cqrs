package com.ecom.core.cqrs.application.service.event.txoutbox;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import com.ecom.core.cqrs.adapter.outbound.repository.EventRepository;
import com.ecom.core.cqrs.adapter.outbound.repository.EventSubscriptionRepository;
import com.ecom.core.cqrs.application.service.event.handler.AsyncEventHandler;
import com.ecom.core.cqrs.domain.event.Event;
import com.ecom.core.cqrs.domain.event.EventWithId;

import java.util.List;

/*
 * Detalhes Importantes:
 * 
 * 1. Concorrência e Locking:
 * 
 * O FOR UPDATE SKIP LOCKED garante que apenas uma instância 
 * do processador bloqueie a subscription por vez, evitando 
 * processamento duplicado em ambientes distribuídos.
 * 
 * O @Async permite que múltiplos handlers sejam processados 
 * em paralelo (cada chamada a processNewEvents() do 
 * EventSubscriptionProcessor roda em uma thread separada).
 * 
 * 
 * 2. Transações:
 * 
 * @Transactional(Propagation.REQUIRES_NEW) no 
 * EventSubscriptionProcessor garante que cada processamento
 * ocorra em uma transação isolada.
 * 
 * Propagation.MANDATORY nos repositórios força o uso de uma 
 * transação existente (garantindo atomicidade nas operações 
 * de BD).
 * 
 * 
 * 3. Checkpointing:
 * 
 * O sistema mantém o estado de processamento usando 
 * LAST_TRANSACTION_ID e LAST_EVENT_ID, permitindo retomar 
 * de onde parou após falhas.
 * 
 * 
 * 4.Extensibilidade:
 * 
 * Novos handlers são adicionados simplesmente implementando 
 * AsyncEventHandler e registrando o bean no Spring.
 * 
 */

@Transactional(propagation = Propagation.REQUIRES_NEW)
@Component
@RequiredArgsConstructor
@Slf4j
public class EventSubscriptionProcessor {

    private final EventSubscriptionRepository subscriptionRepository;
    private final EventRepository eventRepository;

    @Async("eventProcessingExecutor")
    public void processNewEvents(String schemaName, AsyncEventHandler handler, int batchSize) {
    	log.info(" try to get events ...");
        final String subscriptionName = handler.getSubscriptionName();
        this.subscriptionRepository.createSubscriptionIfAbsent(schemaName, subscriptionName);
        this.subscriptionRepository.readCheckpointAndLockSubscription(schemaName, subscriptionName)
                .ifPresentOrElse(checkpoint -> {
                    List<EventWithId<Event>> events = EventSubscriptionProcessor.this.eventRepository.readEventsAfterCheckpoint(
                            schemaName,
                            handler.getAggregateType(),
                            checkpoint.lastProcessedTransactionId(),
                            checkpoint.lastProcessedEventId(), batchSize);
                    if (!events.isEmpty()) {
                        events.forEach(handler::handleEvent);
                        EventWithId<Event> lastEvent = events.get(events.size() - 1);
                        EventSubscriptionProcessor.this.subscriptionRepository.updateEventSubscription(schemaName, subscriptionName,
                                lastEvent.transactionId(), lastEvent.id());
                    }
                }, () -> log.debug("Can't acquire lock on subscription {}", subscriptionName));
    }
}
