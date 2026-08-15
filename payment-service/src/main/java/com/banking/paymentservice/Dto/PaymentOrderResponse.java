package com.banking.paymentservice.Dto;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import java.math.BigDecimal;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class PaymentOrderResponse {

    private String id;
    private String razorpayOrderId;
    private BigDecimal amount;
    private String currency;
    private String status;
    private String description;
    private String razorpayKeyId;

}
