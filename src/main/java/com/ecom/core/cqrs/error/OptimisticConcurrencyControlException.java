package com.ecom.core.cqrs.error;

import com.ecom.core.common.infrastructure.exception.AggregateStateException;

public class OptimisticConcurrencyControlException extends AggregateStateException {

    private static final long serialVersionUID = -7656400412878986742L;

	public OptimisticConcurrencyControlException(long expectedVersion) {
        super("Actual version doesn't match expected version %s", expectedVersion);
    }
}
