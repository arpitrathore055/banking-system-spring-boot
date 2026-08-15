package com.banking.transactionservice.Service;

import com.banking.transactionservice.Client.AccountServiceClient;
import com.banking.transactionservice.Dto.TransactionRequest;
import com.banking.transactionservice.Dto.TransactionResponse;
import com.banking.transactionservice.Entity.Transaction;
import com.banking.transactionservice.Entity.TransactionStatus;
import com.banking.transactionservice.Entity.TransactionType;
import com.banking.transactionservice.Event.TransactionCompletedEvent;
import com.banking.transactionservice.Event.TransactionInitiatedEvent;
import com.banking.transactionservice.Repository.TransactionRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

@Service
@Slf4j
@RequiredArgsConstructor
public class TransactionService {

    private final TransactionRepository transactionRepository;
    private final AccountServiceClient accountServiceClient;
    private final KafkaTemplate<String,Object> kafkaTemplate;
    private final RedisTemplate<String,String> redisTemplate;

    private static final String TRANSACTION_INITIATED_TOPIC="transaction.initiated";
    private static final String TRANSACTION_COMPLETED_TOPIC="transaction.completed";
    private static final String TRANSACTION_REFUNDED_TOPIC="transaction.refunded";
    private static final String FRAUD_DETECTED_TOPIC="fraud.detected";

    /**
     * SAGA STEP-1: Initiate transfer
     * Deducts from sender via feign
     * Saves transaction as PROCESSING
     * Publish event to Kafka for fraud check
     * Returns
     * @param request
     * @return
     */
    public TransactionResponse transferAmount(TransactionRequest request){

        log.info("SAGA START- Transferring amount: {}, from {} -> {}",request.getAmount(),request.getSenderAccountNumber(),request.getReceiverAccountNumber());

        //SAGA STEP-1: Deduct from Sender
        accountServiceClient.deductAccountBalance(request.getSenderAccountNumber(),request.getAmount());

        Transaction transaction= Transaction.builder()
                .senderAccountNumber(request.getSenderAccountNumber())
                .receiverAccountNumber(request.getReceiverAccountNumber())
                .type(TransactionType.TRANSFER)
                .status(TransactionStatus.PROCESSING)
                .description(request.getDescription())
                .amount(request.getAmount())
                .referenceNumber(UUID.randomUUID().toString())
                .build();

        Transaction savedTransaction=transactionRepository.save(transaction);
        log.info("Transaction: {} saved as PROCESSING.",savedTransaction.getId());

        TransactionInitiatedEvent transactionInitiatedEvent=new TransactionInitiatedEvent(
                savedTransaction.getId(),
                savedTransaction.getSenderAccountNumber(),
                savedTransaction.getReceiverAccountNumber(),
                savedTransaction.getAmount(),
                savedTransaction.getDescription()
        );
        kafkaTemplate.send(TRANSACTION_INITIATED_TOPIC,savedTransaction.getId(),transactionInitiatedEvent);
        log.info("SAGA STEP-2: Transaction_Initiated_Event published: {}",savedTransaction.getId());

        return mapToTransactionResponse(savedTransaction);

    }

    private TransactionResponse mapToTransactionResponse(Transaction savedTransaction){

        return TransactionResponse.builder()
                .id(savedTransaction.getId())
                .senderAccountNumber(savedTransaction.getSenderAccountNumber())
                .receiverAccountNumber(savedTransaction.getReceiverAccountNumber())
                .amount(savedTransaction.getAmount())
                .type(savedTransaction.getType())
                .status(savedTransaction.getStatus())
                .description(savedTransaction.getDescription())
                .referenceNumber(savedTransaction.getReferenceNumber())
                .failureReason(savedTransaction.getFailureReason())
                .createdAt(savedTransaction.getCreatedAt())
                .completedAt(savedTransaction.getCompletedAt())
                .build();

    }

    public TransactionResponse getTransactionDetails(String transactionId) {

        Transaction savedTransaction=transactionRepository.findById(transactionId).orElseThrow(() -> new RuntimeException("Transaction not found: "+transactionId));
        return mapToTransactionResponse(savedTransaction);

    }


    public List<TransactionResponse> getUserAccountTransactionHistory(String accountNumber) {

        return transactionRepository
                .findBySenderAccountNumberOrderByCreatedAtDesc(accountNumber)
                .stream()
                .map(this::mapToTransactionResponse)
                .collect(Collectors.toList());

    }

    public TransactionResponse verifyOTP(String transactionId, String otp) {

        log.info("OTP verification for the transaction: {}",transactionId);
        Transaction transaction=transactionRepository.findById(transactionId).orElseThrow(() ->
            new RuntimeException("Transaction: {"+transactionId+"} not found.")
        );
        String otpKey="verification:otp"+transactionId;
        String storedOtp=redisTemplate.opsForValue().get(otpKey);

        if(storedOtp == null){
            //OTP EXPIRED
            log.warn("OTP expired for transaction: {}",transactionId);
            compensateTransaction(transaction,"OTP expired - transaction: {"+transactionId+"} cancelled and amount refunded");
            return mapToTransactionResponse(transaction);
        }

        if(!storedOtp.equals(otp)){

            log.warn("Wrong OTP - blocking account and refunding: {}",transactionId);
            redisTemplate.delete(otpKey);
            blockAccountAndCompensate(transaction,"Wrong OTP entered - cancelling transaction: {"+transactionId+"}, account blocked for security");
            return mapToTransactionResponse(transaction);

        }

        //OTP correct - Complete Transaction
        log.info("OTP verified - completing transaction: {}",transactionId);
        redisTemplate.delete(otpKey);
        completeTransaction(transaction);
        return mapToTransactionResponse(transaction);

    }

    private void compensateTransaction(Transaction transaction,String reason){

        log.warn("SAGA COMPENSATION - refunding: {} amount: {}",transaction.getSenderAccountNumber(),transaction.getAmount());
        //Credit money back to Sender synchronously
        accountServiceClient.creditAccountBalance(
                transaction.getSenderAccountNumber(),
                new BigDecimal(String.valueOf(transaction.getAmount()))
        );
        transaction.setStatus(TransactionStatus.FLAGGED);
        transaction.setFailureReason(reason+" - SAGA Compensation Executed, amount refunded at "+ LocalDateTime.now());
        transactionRepository.save(transaction);

        //Publish refund event - Notification service will alert user
        Map<String,Object> refundEvent=new HashMap<>();
        refundEvent.put("transactionId",transaction.getId());
        refundEvent.put("senderAccountNumber",transaction.getSenderAccountNumber());
        refundEvent.put("amount",transaction.getAmount());
        refundEvent.put("reason",reason);

        kafkaTemplate.send(TRANSACTION_REFUNDED_TOPIC,transaction.getId(),refundEvent);
        log.info("SAGA COMPENSATION COMPLETE - Amount: {} refunded to Account: {}",transaction.getAmount(),transaction.getSenderAccountNumber());

    }

    private void blockAccountAndCompensate(Transaction transaction,String reason){

        //Publishing to fraud.detected topic and account service must block account and compensate
        Map<String,Object> fraudEvent=new HashMap<>();
        fraudEvent.put("transactionId",transaction.getId());
        fraudEvent.put("senderAccountNumber",transaction.getSenderAccountNumber());
        fraudEvent.put("reason",reason);

        kafkaTemplate.send(FRAUD_DETECTED_TOPIC,transaction.getSenderAccountNumber(),fraudEvent);
        log.warn("Fraud.Detected published - account: {} will be blocked, Kindly contact to your bank",transaction.getSenderAccountNumber());

        //SAGA COMPENSATION - refund Sender
        compensateTransaction(transaction,reason);

    }

    private void completeTransaction(Transaction transaction){

        transaction.setStatus(TransactionStatus.COMPLETED);
        transaction.setCompletedAt(LocalDateTime.now());
        transactionRepository.save(transaction);

        TransactionCompletedEvent transactionCompletedEvent=new TransactionCompletedEvent(
                transaction.getId(),
                transaction.getSenderAccountNumber(),
                transaction.getReceiverAccountNumber(),
                transaction.getAmount(),
                transaction.getDescription()
        );
        kafkaTemplate.send(TRANSACTION_COMPLETED_TOPIC,transaction.getId(),transactionCompletedEvent);
        log.info("SAGA COMPLETED - Transaction: {} completed",transaction.getId());

    }

    public void processFraudCheckCleanResult(String transactionId){

        Transaction transaction=transactionRepository.findById(transactionId).orElseThrow(() -> new RuntimeException("Transaction: {"+transactionId+"} not found"));
        if(transaction.getStatus() != TransactionStatus.PROCESSING){
            log.warn("Transaction: {} is not PROCESSING - skipping",transactionId);
            return;
        }

        completeTransaction(transaction);

    }

}
