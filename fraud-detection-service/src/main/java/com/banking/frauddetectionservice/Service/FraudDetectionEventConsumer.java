package com.banking.frauddetectionservice.Service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.util.Map;

@Service
@Slf4j
@RequiredArgsConstructor
public class FraudDetectionEventConsumer {

    private final FraudDetectionService fraudDetectionService;

    /**
     * Listens to Transaction. Initiated topic
     * Every Transaction goes through Fraud Check Before Completing
     * @param payload
     */
    @KafkaListener(topics = "transaction.initiated",groupId="fraud-detection-group")
    public void consumeTransactionInitiated(
            @Payload Map<String,Object> payload
    ){

//        log.info("Payload info:",payload.toString());
        log.info("Received Transaction: {} for Fraud Check.",payload.get("transactionId"));
        try{

            fraudDetectionService.checkTransactionAuthenticity(payload);

        }
        catch(Exception e){

            log.info("Payload info:",payload.toString());
            log.error("Error while consuming transaction initiated");

        }

    }

}
