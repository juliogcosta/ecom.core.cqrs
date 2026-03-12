package com.ecom.core.cqrs.adapter.outbound.repository;

import com.fasterxml.jackson.databind.ObjectMapper;

import com.ecom.core.cqrs.domain.event.Event;
import com.ecom.core.cqrs.domain.event.EventTypeMapper;
import com.ecom.core.cqrs.domain.event.EventWithId;
import jakarta.annotation.Nullable;
import lombok.NonNull;
import lombok.RequiredArgsConstructor;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;

import org.postgresql.util.PGobject;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigInteger;
import java.sql.ResultSet;
import java.sql.Types;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@Slf4j
@Transactional(propagation = Propagation.MANDATORY)
@Repository
@RequiredArgsConstructor
public class EventRepository {

        private final NamedParameterJdbcTemplate jdbcTemplate;
        private final ObjectMapper objectMapper;
        private final EventTypeMapper eventTypeMapper;

        @SneakyThrows
        public <T extends Event> EventWithId<T> appendEvent(String schemaName, @NonNull Event event) {
                if (!schemaName.matches("[a-zA-Z0-9_]+")) { // Permite apenas letras, números e _
                        throw new IllegalArgumentException("Nome de schema inválido: " + schemaName);
                }
                Map<String, Object> map = Map.of("aggregateId", event.getAggregateId(), 
                		"version", event.getVersion(),
                		"eventType", event.getEventType(), 
                		"jsonObj", objectMapper.writeValueAsString(event));
                /*JSONObject js = new JSONObject(map);
                JSONObject jsonObj = new JSONObject(objectMapper.writeValueAsString(event));
                log.info("\n\n > js: {}", js.toString(2));
                log.info("\n\n > jsonObj: {}", jsonObj.toString(2));*/
                
                List<EventWithId<T>> result = this.jdbcTemplate.query(String.format("""
                                INSERT INTO %s.event (TRANSACTION_ID, AGGREGATE_ID, VERSION, EVENT_TYPE, JSON_DATA)
                                VALUES (pg_current_xact_id(), :aggregateId, :version, :eventType, :jsonObj::json)
                                RETURNING ID, TRANSACTION_ID::text, EVENT_TYPE, JSON_DATA
                                """, schemaName),
                                map,
                                this::toEvent);
                return result.get(0);
        }

        public List<EventWithId<Event>> readEvents(String schemaName, @NonNull UUID aggregateId,
                        final @Nullable Integer fromVersion, final @Nullable Integer toVersion) {
                if (!schemaName.matches("[a-zA-Z0-9_]+")) { // Permite apenas letras, números e _
                        throw new IllegalArgumentException("Nome de schema inválido: " + schemaName);
                }
                MapSqlParameterSource parameters = new MapSqlParameterSource();
                parameters.addValue("aggregateId", aggregateId);
                parameters.addValue("fromVersion", fromVersion, Types.INTEGER);
                parameters.addValue("toVersion", toVersion, Types.INTEGER);

                String query = String.format("""
                        SELECT ID,
                        TRANSACTION_ID::text,
                        EVENT_TYPE,
                        JSON_DATA
                   FROM %s.event
                  WHERE AGGREGATE_ID = :aggregateId
                    AND (:fromVersion IS NULL OR VERSION > :fromVersion)
                    AND (:toVersion IS NULL OR VERSION <= :toVersion)
                  ORDER BY VERSION ASC
                 """, schemaName);
                log.debug("\n\n >>> query: {}", query);
                List<EventWithId<Event>> list = this.jdbcTemplate.query(query, parameters, this::toEvent);
                log.debug("\n\n >>> list: {}", list.toString());
                return list;
        }

        public List<EventWithId<Event>> readEventsAfterCheckpoint(String schemaName, @NonNull String aggregateType,
                        @NonNull BigInteger lastProcessedTransactionId, long lastProcessedEventId, int batchSize) {
                if (!schemaName.matches("[a-zA-Z0-9_]+")) { // Permite apenas letras, números e _
                        throw new IllegalArgumentException("Nome de schema inválido: " + schemaName);
                }
                return this.jdbcTemplate.query(
                                String.format("""
                                                SELECT e.ID,
                                                       e.TRANSACTION_ID::text,
                                                       e.EVENT_TYPE,
                                                       e.JSON_DATA
                                                  FROM %s.event e
                                                  JOIN %s.aggregate a on a.ID = e.AGGREGATE_ID
                                                 WHERE a.AGGREGATE_TYPE = :aggregateType
                                                   AND (e.TRANSACTION_ID, e.ID) > (:lastProcessedTransactionId::xid8, :lastProcessedEventId)
                                                   AND e.TRANSACTION_ID < pg_snapshot_xmin(pg_current_snapshot())
                                                 ORDER BY e.TRANSACTION_ID ASC, e.ID ASC
                                                 LIMIT :batchSize
                                                """,
                                                schemaName, schemaName),
                                Map.of("aggregateType", aggregateType, "lastProcessedTransactionId",
                                                lastProcessedTransactionId.toString(), "lastProcessedEventId",
                                                lastProcessedEventId, "batchSize", batchSize),
                                this::toEvent);
        }

        /**
         * CREATE TABLE IF NOT EXISTS ATENDIMENTO_ES.ES_EVENT (
         * ID BIGSERIAL PRIMARY KEY,
         * TRANSACTION_ID XID8 NOT NULL,
         * AGGREGATE_ID UUID NOT NULL REFERENCES ATENDIMENTO_ES.ES_AGGREGATE (ID),
         * VERSION INTEGER NOT NULL,
         * EVENT_TYPE TEXT NOT NULL,
         * JSON_DATA JSON NOT NULL,
         * UNIQUE (AGGREGATE_ID, VERSION)
         * );
         */

        @SuppressWarnings("unchecked")
        @SneakyThrows
        private <T extends Event> EventWithId<T> toEvent(ResultSet rs, int rowNum) {
                long id = rs.getLong("ID");
                String transactionId = rs.getString("TRANSACTION_ID");
                String eventType = rs.getString("EVENT_TYPE");
                PGobject jsonObj = (PGobject) rs.getObject("JSON_DATA");
                String json = jsonObj.getValue();
                log.debug("\n\n >>> json: {}", json);
                Class<? extends Event> eventClass = this.eventTypeMapper.getClassByEventType(eventType);
                log.debug("\n\n >> eventClass: {}", eventClass);
                log.debug("\n\n >>> eventClass.class: {}", eventClass.getClass());
                Event event = this.objectMapper.readValue(json, eventClass);
                log.debug("\n\n >>> event loaded: {}", event);
                return new EventWithId<>(id, new BigInteger(transactionId), (T) event);
        }
}
