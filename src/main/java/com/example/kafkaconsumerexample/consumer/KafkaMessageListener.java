package com.example.kafkaconsumerexample.consumer;

import com.example.kafkaconsumerexample.dto.Customer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.BackOff;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Service;

@Service
public class KafkaMessageListener {
    Logger log = LoggerFactory.getLogger(KafkaMessageListener.class.getName());

    @RetryableTopic(attempts = "4", backOff = @BackOff(delay = 3000, multiplier = 1.5, maxDelay = 15000), exclude = {NullPointerException.class, RuntimeException.class})
    // This annotation is used to enable retry mechanism for the Kafka listener. It will retry the message consumption up to (N-1) times in case of failure so here 3 times.
    @KafkaListener(
            topics = "customer-topic",
            groupId = "consumer-group-id-2")
    public void consumeEvents(Customer customer, @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
                              @Header(KafkaHeaders.OFFSET) long offset) {
        log.info("Consumer consume the events {}", customer.toString());
    }

    @DltHandler
    public void listenDeadLetterTopic(Customer customer, @Header(KafkaHeaders.RECEIVED_TOPIC) String topic, @Header(KafkaHeaders.OFFSET) long offset) {
        log.info("Dead Letter Topic Received Customer Object: {} , from Topic: {} , offset {}", customer, topic, offset);
    }


}
