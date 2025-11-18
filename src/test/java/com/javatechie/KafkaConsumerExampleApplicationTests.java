package com.javatechie;


import com.javatechie.consumer.KafkaMessageListener;
import com.javatechie.dto.Customer;
import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
@Slf4j
class KafkaConsumerExampleApplicationTests {

    @Container
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.4.0")).withKraft();



    @DynamicPropertySource
    public static void initKafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
    }

    @Autowired
    private KafkaTemplate<String,Customer> kafkaTemplate;

    @Test
    public void testConsumeEvents() throws ExecutionException, InterruptedException {
        log.info("testConsumeEvents method execution started");
        kafkaTemplate.send("jawatechie-demo-pojo-obj-send-new", new Customer(785, "test user consumer side", "testconsumer@gmail.com","7849372844")).get();
        // WAIT for the consumer to receive message
        boolean consumed = KafkaMessageListener.latch.await(20, TimeUnit.SECONDS);

        assertTrue(consumed, "Message was NOT consumed!");

        log.info("testConsumeEvents method execution finished");
    }

}
