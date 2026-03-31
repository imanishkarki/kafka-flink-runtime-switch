package com.swift.flinkkafkademo.service;

import com.swift.flinkkafkademo.payload.TransactionDto;

import java.util.List;

public interface TransactionProcessor {
    List<String> sendTransactions(List<TransactionDto> transactions);
    String getMode();
}
