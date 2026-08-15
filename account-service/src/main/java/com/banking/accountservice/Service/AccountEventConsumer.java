package com.banking.accountservice.Service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.Map;

@Service
@Slf4j
@RequiredArgsConstructor
public class AccountEventConsumer {

    private final AccountService accountService;

    /**
     * Consume Transaction.Completed Event from Kafka
     * Credits receiver account
     * @param payload
     */
    @KafkaListener(topics = "transaction.completed")
    public void consumeTransactionCompleted(
            @Payload Map<String,Object> payload
    ) {

        String receiverAccountNumber = null;
        try {

            receiverAccountNumber = (String) payload.get("receiverAccountNumber");
            BigDecimal amount = new BigDecimal(payload.get("amount").toString());
            log.info("Crediting amount: {} to account: {}", amount, receiverAccountNumber);
            accountService.creditAccountBalance(receiverAccountNumber, amount);

        } catch (Exception e) {

            log.error("Error Crediting Account: {}", receiverAccountNumber);

        }

    }

    /**
     * Consume Fraud.Detected Event from Kafka
     * Blocks the flagged account
     * @param payload
     */
    @KafkaListener(topics = "fraud.detected")
    public void consumeFraudDetected(
            @Payload Map<String,Object> payload
    ) {

        String senderAccountNumber = null;
        try {

            senderAccountNumber = (String) payload.get("senderAccountNumber");
            log.info("Fraud Detected, blocking account: {}", senderAccountNumber);
            accountService.blockAccount(senderAccountNumber);

        } catch (Exception e) {

            log.error("Error blocking account: {}", senderAccountNumber);

        }

    }

}
