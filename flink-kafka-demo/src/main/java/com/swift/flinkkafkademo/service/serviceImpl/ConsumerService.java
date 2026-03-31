package com.swift.flinkkafkademo.service.serviceImpl;

import com.swift.flinkkafkademo.payload.TransactionDto;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class ConsumerService {

    @KafkaListener(
            topics = "transaction-topic",
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consume(ConsumerRecord<String, TransactionDto> record) {
        System.out.println("RAW MESSAGE RECEIVED");
        System.out.println("Key   : " + record.key());
        System.out.println("Value : " + record.value());
        System.out.println("Topic : " + record.topic());
        System.out.println("Offset: " + record.offset());
        System.out.println("Kafka");
    }
}
