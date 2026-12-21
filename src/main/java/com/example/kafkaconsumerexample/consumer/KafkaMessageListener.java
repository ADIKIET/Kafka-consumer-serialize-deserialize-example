package com.example.kafkaconsumerexample.consumer;

import com.example.kafkaconsumerexample.dto.Customer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class KafkaMessageListener {
    Logger log = LoggerFactory.getLogger(KafkaMessageListener.class.getName());

    @KafkaListener(
            topics = "customer-topic",
            groupId = "consumer-group-id-2")
    public void consumer(Customer customer) {
        log.info("Consumer consume the events {}", customer.toString());
    }

}
