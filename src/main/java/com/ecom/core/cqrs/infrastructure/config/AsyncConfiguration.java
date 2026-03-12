package com.ecom.core.cqrs.infrastructure.config;

import java.util.concurrent.Executor;
import java.util.concurrent.ThreadPoolExecutor;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.AsyncConfigurer;
import org.springframework.scheduling.annotation.EnableAsync;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import lombok.extern.slf4j.Slf4j;

@Slf4j
@Configuration
@EnableAsync
public class AsyncConfiguration implements AsyncConfigurer {

    @Value("${spring.task.execution.pool.core-size}")
    int coreSize;

    @Value("${spring.task.execution.pool.max-size}")
    int maxSize;

    @Value("${spring.task.execution.pool.queue-capacity}")
    int queueCapacity;

    @Value("${spring.task.execution.pool.keep-alive}")
    int keepAlive;

    @Value("${spring.task.execution.pool.allow-core-thread-timeout}")
    Boolean allowCoreThreadTimeout;
    
    @Value("${spring.task.execution.pool.thread-name-prefix}")
    String threadNamePrefix;
    
    @Value("${spring.task.execution.pool.await-termination-seconds}")
    int awaitTermination;
    
    @Bean(name = "eventProcessingExecutor")
    Executor eventProcessingExecutor() {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        
        // Configuração otimizada para 25 req/s
        executor.setCorePoolSize(coreSize);           // 6 threads core
        executor.setMaxPoolSize(maxSize);             // 12 threads máximo
        executor.setQueueCapacity(queueCapacity);     // 100 tarefas na fila
        executor.setKeepAliveSeconds(keepAlive);      // 45s keep-alive
        executor.setThreadNamePrefix(threadNamePrefix); // "event-async-"
        
        // CONFIGURAÇÕES CRÍTICAS PARA EVITAR MEMORY LEAK
        executor.setAllowCoreThreadTimeOut(allowCoreThreadTimeout); // true - permite cleanup de core threads
        executor.setAwaitTerminationSeconds(awaitTermination);       // 30s para shutdown graceful
        executor.setWaitForTasksToCompleteOnShutdown(true);          // Aguarda tarefas em andamento
        
        // POLÍTICA DE REJEIÇÃO CRÍTICA
        // CallerRunsPolicy: Se pool lotado, executa na thread chamadora
        // Isso cria backpressure natural e evita criação descontrolada de threads
        executor.setRejectedExecutionHandler(new ThreadPoolExecutor.CallerRunsPolicy());
        
        // CONFIGURAÇÕES ADICIONAIS PARA MONITORAMENTO
        executor.setBeanName("eventProcessingExecutor");
        
        executor.initialize();
        
        // Log de configuração
        /*log.info("eventProcessingExecutor configurado:");
        log.info("  Core Pool Size: {}", executor.getCorePoolSize());
        log.info("  Max Pool Size: {}", executor.getMaxPoolSize());
        log.info("  Queue Capacity: {}", executor.getQueueCapacity());
        log.info("  Keep Alive: {}s", executor.getKeepAliveSeconds());
        log.info("  Thread Name Prefix: {}", executor.getThreadNamePrefix());*/
        /*log.info("  Allow Core Thread Timeout: {}", executor.getAllowCoreThreadTimeOut());
        log.info("  Await Termination: {}s", executor.getAwaitTerminationSeconds());*/
        
        return executor;
    }

    @Override
    public Executor getAsyncExecutor() {
        return eventProcessingExecutor();
    }
    
    // BEAN ADICIONAL PARA MONITORAMENTO (OPCIONAL)
    @Bean
    ThreadPoolTaskExecutor monitoringExecutor() {
        ThreadPoolTaskExecutor executor = (ThreadPoolTaskExecutor) eventProcessingExecutor();
        
        // Log periódico das estatísticas do pool (apenas em DEBUG)
        if (log.isDebugEnabled()) {
            log.debug("Thread Pool Stats - Active: {}, Pool Size: {}, Queue Size: {}", 
                     executor.getActiveCount(), 
                     executor.getPoolSize(), 
                     executor.getQueueSize());
        }
        
        return executor;
    }
}