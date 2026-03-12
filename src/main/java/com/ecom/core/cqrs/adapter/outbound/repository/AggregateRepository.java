package com.ecom.core.cqrs.adapter.outbound.repository;

import com.fasterxml.jackson.databind.ObjectMapper;

import com.ecom.core.cqrs.domain.Aggregate;
import com.ecom.core.cqrs.domain.AggregateTypeMapper;
import jakarta.annotation.Nullable;
import lombok.NonNull;
import lombok.RequiredArgsConstructor;
import lombok.SneakyThrows;
import org.postgresql.util.PGobject;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.sql.ResultSet;
import java.sql.Types;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

@Transactional(propagation = Propagation.MANDATORY)
@Repository
@RequiredArgsConstructor
public class AggregateRepository {

        private final NamedParameterJdbcTemplate jdbcTemplate;
        private final ObjectMapper objectMapper;
        private final AggregateTypeMapper aggregateTypeMapper;

        public void createAggregateIfAbsent(String schemaName, @NonNull String aggregateType,
                        @NonNull UUID aggregateId) {
                String command = String.format("""
                                INSERT INTO %s.aggregate (ID, VERSION, AGGREGATE_TYPE)
                                VALUES (:aggregateId, 0, :aggregateType)
                                ON CONFLICT DO NOTHING
                                """, schemaName);
                jdbcTemplate.update(command, Map.of("aggregateId", aggregateId, "aggregateType", aggregateType));
        }

        public boolean checkAndUpdateAggregateVersion(String schemaName, @NonNull UUID aggregateId, int expectedVersion,
                        int newVersion) {
                int updatedRows = jdbcTemplate.update(String.format("""
                                UPDATE %s.aggregate
                                   SET VERSION = :newVersion
                                 WHERE ID = :aggregateId
                                   AND VERSION = :expectedVersion
                                """, schemaName), Map.of("newVersion", newVersion, "aggregateId", aggregateId,
                                "expectedVersion", expectedVersion));
                return updatedRows > 0;
        }

        @SneakyThrows
        public void createAggregateSnapshot(String schemaName, @NonNull Aggregate aggregate) {
                jdbcTemplate.update(String.format("""
                                INSERT INTO %s.aggregate_snapshot (AGGREGATE_ID, VERSION, JSON_DATA)
                                VALUES (:aggregateId, :version, :jsonObj::json)
                                """, schemaName), Map.of("aggregateId", aggregate.getAggregateId(), "version",
                                aggregate.getVersion(), "jsonObj", objectMapper.writeValueAsString(aggregate)));
        }

        public Optional<Aggregate> readAggregateSnapshot(String schemaName, @NonNull UUID aggregateId,
                        @Nullable Integer version) {
                MapSqlParameterSource parameters = new MapSqlParameterSource();
                parameters.addValue("aggregateId", aggregateId);
                parameters.addValue("version", version, Types.INTEGER);

                return jdbcTemplate.query(String.format("""
                                SELECT a.AGGREGATE_TYPE,
                                       s.JSON_DATA
                                  FROM %s.aggregate_snapshot s
                                  JOIN %s.aggregate a ON a.ID = s.AGGREGATE_ID
                                 WHERE s.AGGREGATE_ID = :aggregateId
                                   AND (:version IS NULL OR s.VERSION <= :version)
                                 ORDER BY s.VERSION DESC
                                 LIMIT 1
                                """, schemaName, schemaName), parameters, this::toAggregate).stream().findFirst();
        }

        @SneakyThrows
        private Aggregate toAggregate(ResultSet rs, int rowNum) {
                String aggregateType = rs.getString("AGGREGATE_TYPE");
                PGobject jsonObj = (PGobject) rs.getObject("JSON_DATA");
                String json = jsonObj.getValue();
                Class<? extends Aggregate> aggregateClass = aggregateTypeMapper.getClassByAggregateType(aggregateType);
                return objectMapper.readValue(json, aggregateClass);
        }
}
