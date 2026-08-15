package com.banking.transactionservice.Service;

import com.banking.transactionservice.Entity.Transaction;
import com.banking.transactionservice.Entity.TransactionStatus;
import com.banking.transactionservice.Repository.TransactionRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

@Service
@Slf4j
@RequiredArgsConstructor
public class TransactionEventConsumer {

    private final TransactionRepository transactionRepository;
    private final TransactionService transactionService;
    private final RedisTemplate<String,String> redisTemplate;
    private final KafkaTemplate<String,Object> kafkaTemplate;

    private static final String TRANSACTION_OTP_GENERATED_TOPIC="transaction.otp.generated";

    @Value("${transaction.verification-otp-length}")
    private int verificationOTPLength;

    @Value("${transaction.verification-otp-expiration-time-in-minutes}")
    private int verificationOTPExpirationTimeInMinutes;

    /**
     * Consume Verification.Required
     * Generate OTP and asks user to verify
     * @param payload
     */
    @KafkaListener(topics = "verification.required")
    public void consumeVerificationRequired(
            @Payload Map<String,Object> payload
    ){

        try{

            String transactionId=(String)payload.get("transactionId");
            String senderAccountNumber=(String)payload.get("senderAccountNumber");
            log.info("Line 51: {}",senderAccountNumber);
            String reason=(String)payload.get("reason");

            log.info("Verification required - transaction: {} reason: {}",transactionId,reason);
            Transaction transaction=transactionRepository.findById(transactionId).orElseThrow(
                    () -> new RuntimeException("Transaction: {"+transactionId+"} not found")
            );
            if(transaction.getStatus() != TransactionStatus.PROCESSING){
                log.warn("Transaction: {} is not in PROCESSING state - Skipping",transactionId);
                return;
            }
            //Generate OTP
            String generatedOtp=String.format("%06d",(int)(Math.random() * 900000) + 100000);

            //Store OTP in redis with TTL
            String otpKey="verification:otp"+transactionId;
            redisTemplate.opsForValue().set(otpKey,generatedOtp,verificationOTPExpirationTimeInMinutes,TimeUnit.MINUTES);

            //Updating Transaction Status to PENDING_VERIFICATION
            transaction.setStatus(TransactionStatus.PENDING_VERIFICATION);
            transactionRepository.save(transaction);

            log.info("OTP generated for Transaction: {} and expires in {} minutes",transactionId,verificationOTPExpirationTimeInMinutes);

            //Notify Sender
            Map<String,Object> otpEvent=new HashMap<>();
            otpEvent.put("transactionId",transactionId);
            otpEvent.put("otp",generatedOtp);
            otpEvent.put("senderAccountNumber",senderAccountNumber);
            log.info("Line 80: {}",otpEvent.get("senderAccountNumber"));
            otpEvent.put("reason",reason);
            otpEvent.put("amount",payload.get("amount"));
            otpEvent.put("otpExpirationTime",verificationOTPExpirationTimeInMinutes);

            kafkaTemplate.send(TRANSACTION_OTP_GENERATED_TOPIC,transactionId,otpEvent);

        }
        catch(Exception e){

            log.error("Error handling verification required: {}",e.getMessage());

        }

    }

    @KafkaListener(topics = "fraud.check.clean")
    public void consumeFraudCheckCleanResult(
            @Payload Map<String,Object> payload
    ){

        try{

            String transactionId=(String) payload.get("transactionId");
            transactionService.processFraudCheckCleanResult(transactionId);

        }
        catch(Exception e){

            log.error("Error processing fraud check result: {}",e.getMessage());

        }

    }

}
