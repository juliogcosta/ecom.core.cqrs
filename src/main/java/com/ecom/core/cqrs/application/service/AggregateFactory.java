package com.ecom.core.cqrs.application.service;

import java.util.UUID;

import org.springframework.stereotype.Component;

import com.ecom.core.cqrs.domain.Aggregate;
import com.ecom.core.cqrs.domain.AggregateTypeMapper;
import lombok.RequiredArgsConstructor;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@Component
@RequiredArgsConstructor
public class AggregateFactory {

    private final AggregateTypeMapper aggregateTypeMapper;

    @SneakyThrows(ReflectiveOperationException.class)
    @SuppressWarnings("unchecked")
    public <T extends Aggregate> T newInstance(String aggregateType, UUID aggregateId) {
    	log.debug("\n\n > aggregateType: {}", aggregateType);
    	log.debug("\n\n > aggregateID: {}", aggregateId);
        Class<? extends Aggregate> aggregateClass = aggregateTypeMapper.getClassByAggregateType(aggregateType);
        var constructor = aggregateClass.getDeclaredConstructor(UUID.class, Integer.TYPE);
        return (T) constructor.newInstance(aggregateId, 0);
    }
}
