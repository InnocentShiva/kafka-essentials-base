package com.javatechie.consumer;

import com.javatechie.dto.Customer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.TopicPartition;
import org.springframework.stereotype.Service;

@Service
public class KafkaMessageListener {

    Logger log= LoggerFactory.getLogger(KafkaMessageListener.class);

    @KafkaListener(topics = "jawatechie-demo-pojo-obj-send", groupId = "jt-group-pojo-send", containerFactory = "customerKafkaListenerFactory")
    public void consumeEvents(Customer customer){
        log.info("Consumer1 consume the events {}", customer.toString());
    }

    @KafkaListener(topics = "javastudent-topic", groupId = "jt-group-text-send", containerFactory = "stringKafkaListenerFactory",
            topicPartitions = {@TopicPartition(topic = "javastudent-topic", partitions = {"3"})})
    public void consume2(String message){
        log.info("Consumer2 consume the message {}", message);
    }
//
//    @KafkaListener(topics = "jawatechie-demo33", groupId = "jt-group")
//    public void consume3(String message){
//        log.info("Consumer3 consume the message {}", message);
//    }
//
//    @KafkaListener(topics = "jawatechie-demo33", groupId = "jt-group")
//    public void consume4(String message){
//        log.info("Consumer4 consume the message {}", message);
//    }
//
//    @KafkaListener(topics = "jawatechie-demo33", groupId = "jt-group")
//    public void consume5(String message){
//        log.info("Consumer5 consume the message {}", message);
//    }
//
//    @KafkaListener(topics = "jawatechie-demo33", groupId = "jt-group")
//    public void consume6(String message){
//        log.info("Consumer6 consume the message {}", message);
//    }

}
