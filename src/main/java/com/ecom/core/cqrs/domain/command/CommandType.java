package com.ecom.core.cqrs.domain.command;

public interface CommandType {
    public Class<? extends Command> getCommandClass();
}
