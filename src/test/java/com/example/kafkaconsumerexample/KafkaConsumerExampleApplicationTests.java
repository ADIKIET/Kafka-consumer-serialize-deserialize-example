package com.example.kafkaconsumerexample;

import com.example.kafkaconsumerexample.dto.Customer;
import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.time.Duration;

import static org.awaitility.Awaitility.await;

@Slf4j
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
class KafkaConsumerExampleApplicationTests {

    @Container
    static KafkaContainer kafka = new KafkaContainer("apache/kafka:4.3.2");

    @DynamicPropertySource
    public static void initKafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
    }

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    @Test
    public void testSendEventsToCustomerTopic() {
        log.info("testSendEventsToCustomerTopic() method execution started");
        // Create a sample Customer object
        Customer customer = new Customer("123", "test user", "test@gmail.com", "456789");
        // Send the customer object to the Kafka topic
        kafkaTemplate.send("customer-topic", customer);
        log.info("testSendEventsToCustomerTopic() method execution completed");

        await().pollInterval(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            // Add assertions to verify that the message was consumed successfully
        });
    }

    @Test
    void contextLoads() {
    }

}
