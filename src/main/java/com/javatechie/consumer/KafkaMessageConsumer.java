package com.javatechie.consumer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.javatechie.dto.User;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.SameIntervalTopicReuseStrategy;
import org.springframework.kafka.retrytopic.TopicSuffixingStrategy;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

@Service
@Slf4j
public class KafkaMessageConsumer {

//    @RetryableTopic(attempts = "4", backoff = @Backoff(delay = 5000),topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_INDEX_VALUE)
//    @KafkaListener(topics = "javatechie-usertopic", groupId = "javatechie-group", containerFactory = "userKafkaListenerFactory")
//    public void consumeEvents(User user, @Header(KafkaHeaders.RECEIVED_TOPIC) String topic, @Header(KafkaHeaders.OFFSET) long offset) {
//        try{
//            log.info("Received: {} from {} offset {}",new ObjectMapper().writeValueAsString(user),topic,offset);
//            List<String> restrictedIpList = Stream.of("32.241.244.236", "15.55.49.164", "81.1.95.253", "126.130.43.183").collect(Collectors.toList());
//            if(restrictedIpList.contains(user.getIpAddress())){
//                throw new RuntimeException("Invalid IP Address received !");
//            }
//            log.info("Receive message:{}",new ObjectMapper().writeValueAsString(user));
//        }catch (JsonProcessingException e){
//            e.printStackTrace();
////            log.error("Consumer Exception",e);
//        }
//    }
//
//    @DltHandler
//    public void listenDLT(User user, @Header(KafkaHeaders.RECEIVED_TOPIC) String topic, @Header(KafkaHeaders.OFFSET) long offset) {
//        log.info("DLT Received : {} , from :{} , offset :{}",user.getFirstName()+" "+user.getIpAddress(),topic,offset);
//    }

//    From above code some issues are faced - The issues and their solutions are listed below
//| Issue                         | Root Cause                            | Fix                                                                    |
//|-------------------------------|---------------------------------------|------------------------------------------------------------------------|
//| Only one retry topic created  | Default fixed retry strategy          | Use `topicSuffixingStrategy = SUFFIX_WITH_INDEX_VALUE`                 |
//| No retries happening          | Listener method signature incompatible| Change to `consumeEvents(User user)`                                   |
//| Message goes to DLT immediately | Retry handler couldn’t catch it     | Remove extra parameters                                                |

@RetryableTopic(attempts = "4", include = {RuntimeException.class}, backoff = @Backoff(delay = 5000),topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_INDEX_VALUE, sameIntervalTopicReuseStrategy = SameIntervalTopicReuseStrategy.MULTIPLE_TOPICS )
@KafkaListener(topics = "javatechie-usertopic", groupId = "javatechie-group", containerFactory = "userKafkaListenerFactory")
public void consumeEvents(User user) {

        log.info("Received: {} {}",user.getFirstName(),user.getIpAddress());
        List<String> restrictedIpList = Stream.of("32.241.244.236", "15.55.49.164", "81.1.95.253", "126.130.43.183").collect(Collectors.toList());
        if(restrictedIpList.contains(user.getIpAddress())){
            throw new RuntimeException("Invalid username: "+user.getFirstName()+"Invalid ip address"+user.getIpAddress());
        }
        log.info("Receive message:{}",user);

}

    @DltHandler
    public void listenDLT(User user) {
        log.info("DLT Received : {} ",user.getFirstName()+" "+user.getIpAddress());
    }

}
