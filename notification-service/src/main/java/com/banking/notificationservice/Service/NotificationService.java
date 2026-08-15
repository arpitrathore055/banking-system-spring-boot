package com.banking.notificationservice.Service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.Map;

@Service
@Slf4j
public class NotificationService {

    @KafkaListener(topics = "transaction.otp.generated")
    public void consumeGeneratedOTP(
            @Payload Map<String,Object> payload
    ){

        try{

            String senderAccountNumber=(String)payload.get("senderAccountNumber");
            String otp=(String)payload.get("otp");
            String transactionId=(String)payload.get("transactionId");
            String amount=payload.get("amount").toString();
            String reason=(String)payload.get("reason");
            String otpExpirationTime=payload.get("otpExpirationTime").toString();

            sendAlert(
                    senderAccountNumber,
                    "TRANSACTION VERIFICATION REQUIRED",
                    String.format(
                            "Suspicious Activity Detected on your Account: %s "+
                            "Reason: %s "+
                            "A transaction:{%s} of %s is pending verification. "+
                            "Your OTP is: %s. Valid for %s minutes. "+
                            "If this wasn't you - ignore this message.",
                            senderAccountNumber,
                            reason,
                            transactionId,
                            amount,
                            otp,
                            otpExpirationTime
                    )
            );

        }
        catch(Exception e){

            log.error("Error sending OTP notification: {}",e.getMessage());

        }

    }

    @KafkaListener(topics = "transaction.completed")
    public void consumeTransactionCompleted(
            @Payload Map<String,Object> payload
    ){

        try{

            String senderAccountNumber=(String) payload.get("senderAccountNumber");
            String receiverAccountNumber=(String) payload.get("receiverAccountNumber");
            String amount=payload.get("amount").toString();

            //DEBIT ALERT
            sendAlert(senderAccountNumber,"DEBIT ALERT",
                    String.format(
                            "%s debited from account %s",amount,senderAccountNumber
                    )
            );

            //CREDIT ALERT
            sendAlert(receiverAccountNumber,"CREDIT ALERT",
                    String.format(
                            "%s credited to account %s",amount,receiverAccountNumber
                    )
            );

        }
        catch(Exception e){

            log.error("Error sending transaction notification: {}",e.getMessage());

        }

    }

    @KafkaListener(topics="fraud.detected")
    public void consumeFraudDetected(
            @Payload Map<String,Object> payload
    ){

        try{

            String senderAccountNumber=(String) payload.get("senderAccountNumber");
            String reason=(String) payload.get("reason");
            sendAlert(senderAccountNumber,"SUSPICIOUS ACTIVITY DETECTED",
                String.format("Your account %s has been blocked. "+
                        "Reason: %s." +
                        "Please contact your bank immediately."
                        ,senderAccountNumber,reason)
            );

        }
        catch(Exception e){

            log.error("Error sending fraud alert: {}",e.getMessage());

        }

    }

    @KafkaListener(topics="transaction.refunded")
    public void consumeTransactionRefunded(
            @Payload Map<String,Object> payload
    ){

        try{

            String senderAccountNumber=(String) payload.get("senderAccountNumber");
            String amount=payload.get("amount").toString();
            String reason=(String) payload.get("reason");
            sendAlert(senderAccountNumber,"REFUND PROCESSED",
                    String.format("Your transaction of %s has been cancelled. "+
                                    "Reason: %s "+
                                    "%s has been refunded to account %s.",
                            amount,reason,amount,senderAccountNumber)
            );

        }
        catch(Exception e){

            log.error("Error sending refund notification: {}",e.getMessage());

        }

    }

    @KafkaListener(topics="payment.completed")
    public void consumePaymentCompleted(
            @Payload Map<String,Object> payload
    ){

        try{

            String accountNumber=(String) payload.get("accountNumber");
            String amount=payload.get("amount").toString();
            sendAlert(accountNumber,"PAYMENT SUCCESSFUL",
                    String.format("Payment of %s completed. "+
                                    "Razorpay ID: %s." +
                                    "Please contact your bank immediately."
                            ,amount,payload.get("razorpayPaymentId"))
            );

        }
        catch(Exception e){

            log.error("Error sending payment success notification: {}",e.getMessage());

        }

    }

    @KafkaListener(topics="payment.failed")
    public void consumePaymentFailed(
            @Payload Map<String,Object> payload
    ){

        try{

            String accountNumber=(String) payload.get("accountNumber");
            String amount=payload.get("amount").toString() ;
            sendAlert(accountNumber,"PAYMENT FAILED",
                    String.format("Your payment of %s could not be processed. "+
                                  "Please try to contact support."
                            ,amount)
            );

        }
        catch(Exception e){

            log.error("Error sending payment failure notification: {}",e.getMessage());

        }

    }

    private void sendAlert(String senderAccountNumber,String subject,String message){

        log.info("--------------------------------------------------------");
        log.info("Account: {}",senderAccountNumber);
        log.info("Subject: {}",subject);
        log.info("Message: {}",message);
        log.info("--------------------------------------------------------");

    }

}
