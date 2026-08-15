package com.banking.paymentservice.Service;

import com.banking.paymentservice.Dto.CreatePaymentRequest;
import com.banking.paymentservice.Dto.PaymentOrderResponse;
import com.banking.paymentservice.Entity.Payment;
import com.banking.paymentservice.Entity.PaymentStatus;
import com.banking.paymentservice.Repository.PaymentRepository;
import com.razorpay.Order;
import com.razorpay.RazorpayClient;
import com.razorpay.RazorpayException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.json.JSONObject;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

@Service
@Slf4j
@RequiredArgsConstructor
public class PaymentService {

    private final PaymentRepository paymentRepository;
    private final KafkaTemplate<String,Object> kafkaTemplate;

    @Value("${razorpay.key-id}")
    private String keyId;

    @Value("${razorpay.key-secret}")
    private String keySecret;

    private static final String PAYMENT_COMPLETED_TOPIC="payment.completed";
    private static final String PAYMENT_FAILED_TOPIC="payment.failed";

    /**
     * Create Razorpay payment order
     * Flow:
     * 1. Create Order in RazorPay
     * 2. Save the Payment in DB
     * 3. Return Order details to frontend
     * 4. Frontend shows Razorpay Checkout
     * 5. User pays
     * 6. Razorpay calls webhook
     * @param request
     * @return
     */
    public PaymentOrderResponse createPaymentOrder(CreatePaymentRequest request) throws RazorpayException {

        log.info("Creating Payment Order for account: {} amount: {}",request.getAccountNumber(),request.getAmount());
        RazorpayClient razorPayClient=new RazorpayClient(keyId,keySecret);

        //Converted Amount
        int convertedAmount=request.getAmount().multiply(BigDecimal.valueOf(100)).intValue();

        JSONObject orderRequest=new JSONObject();
        orderRequest.put("amount",convertedAmount);
        orderRequest.put("currency","USD/INR");
        orderRequest.put("receiptId","rcpt_"+ System.currentTimeMillis() +UUID.randomUUID().toString().replace("-","").substring(0,10));

        Order razorpayOrder=razorPayClient.orders.create(orderRequest);
        log.info("Razorpay Order Created: {}",razorpayOrder.get("id").toString());

        //Save payment record in DB
        Payment payment=new Payment();
        payment.builder()
                .razorpayOrderId(razorpayOrder.get("id").toString())
                .accountNumber(request.getAccountNumber())
                .amount(request.getAmount())
                .currency("USD/INR")
                .status(PaymentStatus.CREATED)
                .description(request.getDescription())
                .build();

        Payment savedPayment=paymentRepository.save(payment);
        return PaymentOrderResponse.builder()
                .id(savedPayment.getId())
                .razorpayOrderId(razorpayOrder.get("id").toString())
                .amount(request.getAmount())
                .currency("USD/INR")
                .status("CREATED")
                .razorpayKeyId(keyId)
                .build();

    }

    public void handleWebhook(Map<String,Object> payload){

        log.info("received Razorpay webhook: {}",payload.get("event"));
        String event=(String)payload.get("event");

        if("payment.captured".equals(event)){
            handlePaymentSuccess(payload);
        }
        else if("payment.failed".equals(event)){
            handlePaymentFailure(payload);
        }

    }

    private void handlePaymentSuccess(Map<String,Object> payload){

        try{

            Map<String,Object> paymentData=extractPaymentData(payload);
            String orderId=(String)paymentData.get("order_id");
            String paymentId=(String)paymentData.get("id");

            Payment payment=paymentRepository.findByRazorpayOrderId(orderId).orElseThrow(() -> new RuntimeException("Payment not found for order: "+orderId));

            payment.setRazorpayPaymentId(paymentId);
            payment.setStatus(PaymentStatus.COMPLETED);
            paymentRepository.save(payment);

            //Publish Payment completed event to kafka
            Map<String,Object> paymentCompletedEvent=new HashMap<>();
            paymentCompletedEvent.put("paymentId",payment.getId());
            paymentCompletedEvent.put("accountNumber",payment.getAccountNumber());
            paymentCompletedEvent.put("amount",payment.getAmount());
            paymentCompletedEvent.put("razorpayPaymentId",paymentId);

            kafkaTemplate.send(PAYMENT_COMPLETED_TOPIC,payment.getId(),paymentCompletedEvent);
            log.info("Payment: {} Completed",payment.getId());

        }
        catch(Exception e){

            log.error("Error Handling payment success: {}",e.getMessage());

        }

    }

    private void handlePaymentFailure(Map<String,Object> payload){

        try{

            Map<String,Object> paymentData=extractPaymentData(payload);
            String orderId=(String)paymentData.get("order_id");
            Payment payment=paymentRepository.findByRazorpayOrderId(orderId).orElseThrow(() -> new RuntimeException("Payment not found for order: "+orderId));

            payment.setStatus(PaymentStatus.FAILED);
            payment.setFailureReason("Payment failed via Razorpay.");
            paymentRepository.save(payment);

            //Publish Payment failed event to kafka
            Map<String,Object> paymentFailedEvent=new HashMap<>();
            paymentFailedEvent.put("paymentId",payment.getId());
            paymentFailedEvent.put("accountNumber",payment.getAccountNumber());
            paymentFailedEvent.put("amount",payment.getAmount());
            paymentFailedEvent.put("reason","Payment failed via Razorpay.");

            kafkaTemplate.send(PAYMENT_FAILED_TOPIC,payment.getId(),paymentFailedEvent);
            log.warn("Payment: {} Failed",payment.getId());

        }
        catch(Exception e){

            log.error("Error Handling payment failure: {}",e.getMessage());

        }

    }

    private Map<String,Object> extractPaymentData(Map<String,Object> payload){

        Map<String,Object> entity=(Map<String,Object>)payload.get("payload");
        Map<String,Object> paymentWrapper=(Map<String,Object>)entity.get("payment");
        return (Map<String,Object>)paymentWrapper.get("entity");

    }

}
