package com.ecom.core.cqrs.application.service.command.handler;

import jakarta.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import com.ecom.core.cqrs.application.usecase.CommandHandler;
import com.ecom.core.cqrs.domain.Aggregate;
import com.ecom.core.cqrs.domain.command.Command;

@Component
@Slf4j
public class DefaultCommandHandlerImpl implements CommandHandler<Command> {

    @Override
    public void handle(Aggregate aggregate, Command command) {
        aggregate.process(command);
    }

    @Nonnull
    @Override
    public Class<Command> getCommandType() {
        return Command.class;
    }
}
