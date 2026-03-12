package com.ecom.core.cqrs.application.service.event.txoutbox.readpriory;

import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Executors;

import org.postgresql.PGNotification;
import org.postgresql.jdbc.PgConnection;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.jdbc.DataSourceProperties;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import com.ecom.core.cqrs.application.service.event.handler.AsyncEventHandler;
import com.ecom.core.cqrs.application.service.event.txoutbox.EventSubscriptionProcessor;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;

@Component
@ConditionalOnProperty(name = "event-sourcing.subscriptions", havingValue = "postgres-channel")
//@RequiredArgsConstructor
@Slf4j
public class PostgresChannelEventSubscriptionProcessor {

	@Value("${event-sourcing.polling-subscriptions.batch-size}")
	private int batchSize;

	@Value("${db.schema}")
	private String schemaName;

	private final List<AsyncEventHandler> eventHandlers;
	private final EventSubscriptionProcessor eventSubscriptionProcessor;
	private final DataSourceProperties dataSourceProperties;

	// 1: Usar executor injetado
	private final Executor eventProcessingExecutor;

	// 2: Controle de backpressure
	private final Semaphore processingPermits = new Semaphore(25); // Máximo 25 simultâneos

	// 3: Executor dedicado para reconexão (controlado)
	private final ScheduledExecutorService reconnectExecutor = Executors.newSingleThreadScheduledExecutor(r -> {
		Thread t = new Thread(r, "postgres-reconnect");
		t.setDaemon(true);
		return t;
	});

	private CountDownLatch latch = new CountDownLatch(0);
	private Future<?> future = CompletableFuture.completedFuture(null);

	// 4: Controles de estado thread-safe
	private final AtomicBoolean active = new AtomicBoolean(false);
	private volatile PgConnection connection;

	// 5: Construtor explícito para injeção correta
	public PostgresChannelEventSubscriptionProcessor(List<AsyncEventHandler> eventHandlers,
			EventSubscriptionProcessor eventSubscriptionProcessor, DataSourceProperties dataSourceProperties,
			@Qualifier("eventProcessingExecutor") Executor eventProcessingExecutor) {
		this.eventHandlers = eventHandlers;
		this.eventSubscriptionProcessor = eventSubscriptionProcessor;
		this.dataSourceProperties = dataSourceProperties;
		this.eventProcessingExecutor = eventProcessingExecutor;
	}

	@EventListener(ApplicationReadyEvent.class)
	public synchronized void start() {
		if (this.latch.getCount() > 0) {
			log.warn("PostgreSQL listener already running, ignoring start request");
			return;
		}

		this.active.set(true);
		this.latch = new CountDownLatch(1);

		log.info("Starting PostgreSQL channel event subscription processor");

		// 6: Usar executor injetado para thread principal
		this.future = CompletableFuture.runAsync(() -> {
			try {
				// Processamento inicial
				log.info("Processing initial events for {} handlers", eventHandlers.size());
				this.eventHandlers.forEach(handler -> this.processNewEventsWithBackpressure(this.schemaName, handler));

				// Loop principal
				this.runNotificationLoop();

			} catch (Exception e) {
				log.error("Fatal error in notification loop", e);
			} finally {
				this.latch.countDown();
				log.info("PostgreSQL notification loop ended");
			}
		}, this.eventProcessingExecutor);
	}

	// 7: Loop principal com gerenciamento robusto de conexão
	private void runNotificationLoop() {
		int reconnectAttempts = 0;
		final int maxReconnectAttempts = 10;

		while (this.active.get()) {
			PgConnection conn = null;
			try {
				// Estabelecer conexão
				conn = this.createConnection();
				this.setupConnection(conn);
				this.connection = conn;
				reconnectAttempts = 0; // Reset contador

				log.info("PostgreSQL LISTEN connection established successfully");

				// Loop de escuta
				while (this.active.get() && !conn.isClosed()) {
					try {
						// 8: Timeout controlado para evitar blocking infinito
						PGNotification[] notifications = conn.getNotifications(5000); // 5s timeout

						if (!this.active.get())
							break;

						if (notifications != null && notifications.length > 0) {
							log.debug("Received {} notifications", notifications.length);
							this.processNotifications(notifications);
						}

					} catch (SQLException e) {
						log.warn("Error reading notifications, will reconnect", e);
						break; // Sair do loop interno para reconectar
					}
				}

			} catch (SQLException e) {
				reconnectAttempts++;
				if (this.active.get()) {
					long backoffMs = Math.min(1000 * (1L << Math.min(reconnectAttempts, 6)), 30000);
					log.error("Connection failed (attempt {}/{}), will retry in {}ms", reconnectAttempts,
							maxReconnectAttempts, backoffMs, e);

					if (reconnectAttempts >= maxReconnectAttempts) {
						log.error("Max reconnection attempts reached, stopping processor");
						this.active.set(false);
						break;
					}

					this.sleep(backoffMs);
				}
			} finally {
				// 9: Sempre fechar conexão no finally
				this.closeConnectionSafely(conn);
				this.connection = null;
			}
		}
	}

	// 10: Criação de conexão isolada
	private PgConnection createConnection() throws SQLException {
		String url = this.dataSourceProperties.determineUrl();
		String username = this.dataSourceProperties.determineUsername();
		String password = this.dataSourceProperties.determinePassword();

		log.debug("Creating PostgreSQL connection to: {}", url);

		return DriverManager.getConnection(url, username, password).unwrap(PgConnection.class);
	}

	// 11: Setup de conexão isolado
	private void setupConnection(PgConnection conn) throws SQLException {
		try (Statement stmt = conn.createStatement()) {
			stmt.execute("LISTEN channel_event_notify");
			log.debug("LISTEN command executed successfully");
		}
	}

	// 12: Fechamento seguro de conexão
	private void closeConnectionSafely(PgConnection conn) {
		if (conn != null) {
			try {
				if (!conn.isClosed()) {
					// Tentar fazer UNLISTEN antes de fechar
					try (Statement stmt = conn.createStatement()) {
						stmt.execute("UNLISTEN channel_event_notify");
					} catch (SQLException e) {
						log.debug("Error during UNLISTEN (connection may be broken)", e);
					}
					conn.close();
				}
			} catch (SQLException e) {
				log.debug("Error closing PostgreSQL connection", e);
			}
		}
	}

	// 13: Processamento otimizado de notificações
	private void processNotifications(PGNotification[] notifications) {
		for (PGNotification notification : notifications) {
			if (!this.active.get())
				break;

			String aggregateType = notification.getParameter();

			// Filtrar handlers relevantes
			List<AsyncEventHandler> matchingHandlers = this.eventHandlers.stream()
					.filter(handler -> handler.getAggregateType().equals(aggregateType)).toList();

			if (!matchingHandlers.isEmpty()) {
				log.debug("Processing notification for aggregate: {} (handlers: {})", aggregateType,
						matchingHandlers.size());

				// Processar cada handler de forma independente
				for (AsyncEventHandler handler : matchingHandlers) {
					if (this.active.get()) {
						CompletableFuture
								.runAsync(() -> this.processNewEventsWithBackpressure(this.schemaName, handler),
										this.eventProcessingExecutor)
								.exceptionally(throwable -> {
									log.warn("Error processing events for handler {}", handler.getSubscriptionName(),
											throwable);
									return null;
								});
					}
				}
			}
		}
	}

	// 14: Processamento com backpressure e timeout
	private void processNewEventsWithBackpressure(String schemaName, AsyncEventHandler handler) {
		try {
			// Tentar adquirir permissão com timeout
			if (processingPermits.tryAcquire(500, TimeUnit.MILLISECONDS)) {
				try {
					this.eventSubscriptionProcessor.processNewEvents(schemaName, handler, this.batchSize);
				} finally {
					processingPermits.release();
				}
			} else {
				log.warn("Backpressure: skipping event processing for {} (too many concurrent operations)",
						handler.getSubscriptionName());
			}
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			log.debug("Event processing interrupted for {}", handler.getSubscriptionName());
		} catch (Exception e) {
			log.warn("Failed to process events for subscription {}", handler.getSubscriptionName(), e);
		}
	}

	// 15: Sleep com interrupção
	private void sleep(long millis) {
		try {
			Thread.sleep(millis);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		}
	}

	@PreDestroy
	public synchronized void stop() {
		log.info("Stopping PostgreSQL channel event subscription processor");

		// Sinalizar para parar
		this.active.set(false);

		// Cancelar future
		if (this.future != null && !this.future.isDone()) {
			this.future.cancel(true);
		}

		// Fechar conexão atual
		this.closeConnectionSafely(this.connection);

		// 16: Shutdown correto dos executors
		this.reconnectExecutor.shutdown();
		try {
			if (!this.reconnectExecutor.awaitTermination(5, TimeUnit.SECONDS)) {
				this.reconnectExecutor.shutdownNow();
			}
		} catch (InterruptedException e) {
			this.reconnectExecutor.shutdownNow();
			Thread.currentThread().interrupt();
		}

		// Aguardar latch
		try {
			if (!this.latch.await(10, TimeUnit.SECONDS)) {
				log.error("Failed to stop PostgreSQL processor within timeout");
			}
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			log.warn("Interrupted while stopping processor");
		}

		log.info("PostgreSQL channel event subscription processor stopped successfully");
	}
}