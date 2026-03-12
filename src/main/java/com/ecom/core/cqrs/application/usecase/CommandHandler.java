package com.ecom.core.cqrs.application.usecase;

import com.ecom.core.cqrs.domain.Aggregate;
import com.ecom.core.cqrs.domain.command.Command;
import jakarta.annotation.Nonnull;

public interface CommandHandler<T extends Command> {

    public void handle(Aggregate aggregate, Command command);

    @Nonnull
    public Class<T> getCommandType();
}
