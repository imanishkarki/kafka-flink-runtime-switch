package com.swift.flinkkafkademo.payload;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.sql.Timestamp;

@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class ProcessedTransaction {
    private String senderId;
    private Double amount;
    private Timestamp processedAt;
    private String status;
}