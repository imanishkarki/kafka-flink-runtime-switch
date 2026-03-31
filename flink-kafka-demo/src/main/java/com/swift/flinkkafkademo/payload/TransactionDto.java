package com.swift.flinkkafkademo.payload;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class TransactionDto {
  //private String remittanceId;
    private String senderId;
    private String receiverId;
    private double amount;
    private String currency;
    private double exchangeRate;
    private long timestamp;
}
