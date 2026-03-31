package com.swift.flinkkafkademo.service.serviceImpl;

import com.swift.flinkkafkademo.payload.TransactionDto;
import com.swift.flinkkafkademo.service.TransactionProcessor;
import lombok.RequiredArgsConstructor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
@RequiredArgsConstructor
public class ProducerService implements TransactionProcessor {

    private  final KafkaTemplate<String, Object> kafkaTemplate;
    private static final String TOPIC = "transaction-topic";

    public void sendTransaction(TransactionDto transactions){
        kafkaTemplate.send(TOPIC, transactions.getSenderId(), transactions);

    }

    public List<String> sendTransactions(List<TransactionDto> transactions){
        transactions.forEach(this::sendTransaction);
        return null;
    }

    public String getMode(){
        return "KAFKA";
    }

}
