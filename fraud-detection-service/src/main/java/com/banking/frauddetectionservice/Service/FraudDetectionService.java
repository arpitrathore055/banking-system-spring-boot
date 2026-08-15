package com.banking.frauddetectionservice.Service;

import com.banking.frauddetectionservice.Client.AccountServiceClient;
import com.banking.frauddetectionservice.Model.FraudCheckResult;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

@Service
@Slf4j
@RequiredArgsConstructor
public class FraudDetectionService {

    private final AccountServiceClient accountServiceClient;

    @Value("${fraud.max-transactions-allowed-per-minute}")
    private int maxTransactionsAllowedPerMinute;

    @Value("${fraud.suspicious-amount-multiplier}")
    private double suspiciousAmountMultiplier;

    @Value("${fraud.max-account-balance-percentage}")
    private Double maxAccountBalancePercentage;

    private final KafkaTemplate kafkaTemplate;
    private final RedisTemplate<String,String> redisTemplate;

    private static final String VERIFICATION_REQUIRED_TOPIC="verification.required";
    private static final String FRAUD_CHECK_CLEAN_RESULT_TOPIC="fraud.check.clean";

    public void checkTransactionAuthenticity(Map<String, Object> payload) {

        String transactionId=(String)payload.get("transactionId");
//        log.info("Payload details inside service: {}",transactionId);
        String senderAccountNumber=(String)payload.get("senderAccountNumber");
//        log.info("Payload details inside service: {}",senderAccountNumber);
        BigDecimal amount=new BigDecimal(payload.get("amount").toString());
//        log.info("Payload details inside service: {}",amount);

        //fetch available balance using accountService
        BigDecimal senderAccountBalance=accountServiceClient.getAccountBalance(senderAccountNumber);

        log.info("Checking Transaction: {} on Account: {} of amount: {}, Available Balance: {}",transactionId,senderAccountNumber,senderAccountBalance);
        FraudCheckResult result =performFraudChecks(senderAccountNumber,amount,senderAccountBalance);

        if(result.getIsFraud()){
            log.info("Suspicious Activity Detected - account: {}, reason: {} - requesting OTP verification",senderAccountNumber,result.getReason());

            Map<String,Object> verificationEvent=new HashMap<>();
            verificationEvent.put("transactionId",transactionId);
            verificationEvent.put("senderAccountNumber",senderAccountNumber);
            verificationEvent.put("amount",amount);
            verificationEvent.put("reason",result.getReason());

            kafkaTemplate.send(VERIFICATION_REQUIRED_TOPIC,transactionId,verificationEvent);
        }
        else {

            log.info("Valid Transaction.");
            Map<String,Object> validTransactionEvent=new HashMap<>();
            validTransactionEvent.put("transactionId",transactionId);
            validTransactionEvent.put("isFraudTransaction",false);
            validTransactionEvent.put("reason",null);

            kafkaTemplate.send(FRAUD_CHECK_CLEAN_RESULT_TOPIC,transactionId,validTransactionEvent);

        }

    }

    private FraudCheckResult performFraudChecks(
            String senderAccountNumber,
            BigDecimal amount,
            BigDecimal senderAccountBalance
    ){

        /**
         * 3 Kinds of Checks
         * 1. Velocity check - triggering multiple transactions/second, for example- 5 or above transactions/60secs[1min]
         * 2. Transaction amount 3X or 5X, of user's average transaction amount
         * 3. Balance Check - if transaction included 90% of available user account balance
         */

        //Velocity Check
        if(isVelocityExceeded(senderAccountNumber)){
            return new FraudCheckResult(
                    true,"Too many Transactions in 60 seconds - Velocity Limit Exceeded"
            );
        }

        //Amount Check
        if(isAmountSuspicious(senderAccountNumber,amount)){
            return new FraudCheckResult(
                    true,"Unusual Transaction amount - exceeds 3X your average"
            );
        }

        //Balance Check
        if(senderAccountBalance.compareTo(BigDecimal.ZERO) > 0 && isBalanceCheckFailed(senderAccountBalance,amount)){
            return new FraudCheckResult(
                    true,"Transaction exceeds 90% of account balance"
            );
        }

        return new FraudCheckResult(
                false,"null"
        );

    }

    private Boolean isVelocityExceeded(String senderAccountNumber){

        String key="fraud:velocity"+senderAccountNumber;
        Long transactionRequestedCount=redisTemplate.opsForValue().increment(key);

        if(transactionRequestedCount != null && transactionRequestedCount == 1){
            redisTemplate.expire(key,60, TimeUnit.SECONDS);
        }
        log.info("Velocity Check - account: {} count: {}/{}",senderAccountNumber,transactionRequestedCount,maxTransactionsAllowedPerMinute);

        return transactionRequestedCount != null && transactionRequestedCount > maxTransactionsAllowedPerMinute;

    }

    private Boolean isAmountSuspicious(String senderAccountNumber,BigDecimal amount){

        String key="fraud:average_amount"+senderAccountNumber;
        String averageStr=redisTemplate.opsForValue().get(key);

        if(averageStr == null){
            redisTemplate.opsForValue().set(key,amount.toString());
            return false;
        }

        BigDecimal calculatedAverageAmount=new BigDecimal(averageStr);
        BigDecimal threshold= calculatedAverageAmount.multiply(BigDecimal.valueOf(suspiciousAmountMultiplier));

        //Update Running Average
        BigDecimal newUpdatedAverage=calculatedAverageAmount.add(amount).divide(BigDecimal.valueOf(2),2, RoundingMode.HALF_UP);
        redisTemplate.opsForValue().set(key,newUpdatedAverage.toString());

        log.info("Amount Check - amount: {} threshold: {} suspicious",amount,threshold,amount.compareTo(threshold) > 0);
        return amount.compareTo(threshold) > 0;

    }

    private Boolean isBalanceCheckFailed(BigDecimal senderAccountBalance, BigDecimal amount){

        BigDecimal maxAllowed=senderAccountBalance.multiply(BigDecimal.valueOf(maxAccountBalancePercentage));
        log.info("Balance Check - amount: {} maxAllowed: {} suspicious: {}",amount,maxAllowed,amount.compareTo(maxAllowed) > 0);
        return amount.compareTo(maxAllowed) > 0;

    }

}
