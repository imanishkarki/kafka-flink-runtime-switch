package com.swift.flinkkafkademo.controller;

import com.swift.flinkkafkademo.payload.TransactionDto;
import com.swift.flinkkafkademo.processor.TransactionRouter;
import com.swift.flinkkafkademo.service.serviceImpl.FlinkService;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequiredArgsConstructor
@RequestMapping("/api/transactions")
public class TransactionController {

    private final  FlinkService flinkService;
    private final TransactionRouter transactionRouter;

    @PostMapping("/batch")
    public List<String> sendTransaction(@RequestBody List<TransactionDto> transactions){
        return flinkService.sendTransactions(transactions);
    }

    @PostMapping("/batch/kafka")
    public List<String> sendTransactionWithKafka(@RequestBody List<TransactionDto> transactions){
        return flinkService.sendTransactions(transactions);
    }

    /**
     * This is the SINGLE API that switches behavior at runtime.
     * It doesn't know about Kafka or Flink; it just trusts the Router.
     */
    @PostMapping("/process")
    public List<String> processTransactions(@RequestBody List<TransactionDto> transactions) {
        return transactionRouter.route(transactions);
    }

    /**
     * Optional: A "Status" API so you can see which mode is currently active
     * without checking the logs or the Config Server.
     */
    @GetMapping("/status")
    public String getActiveMode() {
        return "Current Active Processing Mode: " + transactionRouter.getActiveMode();
    }

}
