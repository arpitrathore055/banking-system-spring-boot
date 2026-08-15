package com.banking.accountservice.Controller;

import com.banking.accountservice.Dto.AccountResponse;
import com.banking.accountservice.Dto.CreateAccountRequest;
import com.banking.accountservice.Service.AccountService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;

@RestController
@RequestMapping("/api/v1/accounts")
@Slf4j
@RequiredArgsConstructor
public class AccountController {

    private final AccountService accountService;
    /*
    createAccount
    getAccountDetails
    getAccountBalance
    blockAccount
    deductAccountBalance
    * */

    @PostMapping
    public ResponseEntity<AccountResponse> createAccount(
            @Valid @RequestBody CreateAccountRequest request
    ){
        return ResponseEntity.status(HttpStatus.CREATED).body(accountService.createAccount(request));
    }

    @GetMapping("/{accountNumber}")
    public ResponseEntity<AccountResponse> getAccountDetails(
            @PathVariable String accountNumber
    ){
        return ResponseEntity.ok(accountService.getAccountDetails(accountNumber));
    }

    @GetMapping("/{accountNumber}/balance")
    public ResponseEntity<BigDecimal> getAccountBalance(
            @PathVariable String accountNumber
    ){
        return ResponseEntity.ok(accountService.getAccountBalance(accountNumber));
    }

    @PutMapping("/{accountNumber}/block")
    public ResponseEntity<String> blockAccount(
            @PathVariable String accountNumber
    ){
        accountService.blockAccount(accountNumber);
        return ResponseEntity.ok("Account: "+accountNumber+" blocked successfully.");
    }

    /*
    * SAGA STEP-1 Deduce Balance
    * Called by Transaction Service when transfer is initiated
    * */

    @PutMapping("/{accountNumber}/deduct")
    public ResponseEntity<String> deductAccountBalance(
            @PathVariable String accountNumber,
            @RequestParam BigDecimal amount
    ){
        accountService.deductAccountBalance(accountNumber,amount);
        return ResponseEntity.ok("The amount has been deduced successfully.");
    }

    /*
    * SAGA STEP-4 Compensating Transaction Endpoint
    * Called by Transaction Service in two scenarios
    * 1.Fraud Detected -> Refund Sender(undo Step-1)
    * 2.Transaction Completed -> Credit Receiver
    * */

    @PutMapping("/{accountNumber}/credit")
    public ResponseEntity<String> creditAccountBalance(
            @PathVariable String accountNumber,
            @RequestParam BigDecimal amount
    ){
        accountService.creditAccountBalance(accountNumber,amount);
        return ResponseEntity.ok("The amount has been credited successfully.");
    }

}
