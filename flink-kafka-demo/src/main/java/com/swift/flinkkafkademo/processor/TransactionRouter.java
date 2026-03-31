package com.swift.flinkkafkademo.processor;

import com.swift.flinkkafkademo.payload.TransactionDto;
import com.swift.flinkkafkademo.service.TransactionProcessor;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.cloud.context.config.annotation.RefreshScope;

import java.util.List;

@Service("appTransactionRouter")
@RequiredArgsConstructor
@RefreshScope
// CRITICAL: This allows the switch to happen at runtime
public class TransactionRouter {

    @Value("${app.transaction.mode:KAFKA}")
    private String activeMode;

    private final List<TransactionProcessor> processors;

    public List<String> route(List<TransactionDto> transactions) {
        // Find the implementation that matches the current Config Server value
        return processors.stream()
                .filter(p -> p.getMode().equalsIgnoreCase(activeMode))
                .findFirst()
                .orElseThrow(() -> new RuntimeException("Unsupported mode: " + activeMode))
                .sendTransactions(transactions);
    }
    // This helper method allows the Controller to show the current mode

    public String getActiveMode() {
        return this.activeMode;
    }
}