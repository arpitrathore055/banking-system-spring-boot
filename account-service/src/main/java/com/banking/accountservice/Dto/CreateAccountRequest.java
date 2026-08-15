package com.banking.accountservice.Dto;

import jakarta.validation.constraints.Email;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class CreateAccountRequest {

    @NotBlank(message="Account Holder Name is required.")
    private String accountHolderName;

    @NotBlank(message="Email is required.")
    @Email(message="Invalid Email Format.")
    private String email;

    @NotBlank(message="Phone Number is required.")
    private String phone;

    @NotNull(message="Account type is required.")
    private String accountType;

    @NotNull(message="Initial Deposit should be positive.")
    @Positive(message="Initial Deposit cannot be negative.")
    private BigDecimal initialDeposit;

}
