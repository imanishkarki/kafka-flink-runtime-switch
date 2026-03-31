package com.swift.flinkkafkademo.service.serviceImpl;

import com.swift.flinkkafkademo.payload.ProcessedTransaction;
import com.swift.flinkkafkademo.payload.TransactionDto;
import com.swift.flinkkafkademo.service.TransactionProcessor;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.JdbcSink;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.springframework.cloud.context.config.annotation.RefreshScope;
import org.springframework.stereotype.Service;

import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

import org.apache.flink.util.CloseableIterator;
import org.springframework.beans.factory.annotation.Value;


@Slf4j
@Service

public class FlinkService implements TransactionProcessor {

    @Value("${spring.datasource.url}")
    private String dbUrl;

    @Value("${spring.datasource.username}")
    private String dbUsername;

    @Value("${spring.datasource.password}")
    private String dbPassword;

    @Override
    public List<String> sendTransactions(List<TransactionDto> transactions) {
        try {
            // Initialize local Flink Environment
            StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
            env.setParallelism(1);

            // 1. Source: Convert the list from the Controller into a Flink Stream
            DataStream<TransactionDto> stream = env.fromCollection(transactions);

            // 2. Transformation: Map DTO to Processed Entity
            DataStream<ProcessedTransaction> pojoStream = stream.map(dto -> {
                ProcessedTransaction pojo = new ProcessedTransaction();
                pojo.setSenderId(dto.getSenderId());
                pojo.setAmount(dto.getAmount());
                pojo.setProcessedAt(Timestamp.valueOf(LocalDateTime.now()));
                pojo.setStatus(dto.getAmount() > 1000 ? "HIGH_VALUE" : "NORMAL");
                return pojo;
            });

            // Optional: Print to terminal to verify data flow in IntelliJ
            pojoStream.print("FLINK-PROCESSOR");

            // 3. Sink: Securely write to PostgreSQL
            pojoStream.addSink(JdbcSink.sink(
                    "INSERT INTO processed_metrics (sender_id, amount, processed_at, status) VALUES (?, ?, ?, ?)",
                    (statement, pojo) -> {
                        statement.setString(1, pojo.getSenderId());
                        statement.setDouble(2, pojo.getAmount());
                        statement.setTimestamp(3, pojo.getProcessedAt());
                        statement.setString(4, pojo.getStatus());
                    },
                    JdbcExecutionOptions.builder()
                            .withBatchSize(1)          // Flush immediately for testing
                            .withBatchIntervalMs(0)
                            .withMaxRetries(0)
                            .build(),
                    new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                            .withUrl(dbUrl)
                            .withDriverName("org.postgresql.Driver")
                            .withUsername(dbUsername)
                            .withPassword(dbPassword)
                            .build()
            ));

            // 4. Blocking Execution
            // This ensures the Sink finishes before Spring returns the response
            log.info("Starting Flink Job for {} transactions...", transactions.size());
            env.execute("Postgres Sink Job - " + LocalDateTime.now());

            // Return confirmation list
            return transactions.stream()
                    .map(t -> "Flink Processed and Saved: " + t.getSenderId())
                    .collect(Collectors.toList());

        } catch (Exception e) {
            log.error("CRITICAL: Flink execution failed!", e);
            return List.of("Error during Flink execution: " + e.getMessage());
        }
    }

    @Override
    public String getMode() {
        return "FLINK";
    }
}