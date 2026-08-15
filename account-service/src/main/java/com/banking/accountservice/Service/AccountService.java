package com.banking.accountservice.Service;

import com.banking.accountservice.Dto.AccountResponse;
import com.banking.accountservice.Dto.CreateAccountRequest;
import com.banking.accountservice.Entity.AccountStatus;
import com.banking.accountservice.Entity.AccountType;
import com.banking.accountservice.Entity.UserAccount;
import com.banking.accountservice.Repository.AccountRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.security.SecureRandom;

@Service
@Slf4j
@RequiredArgsConstructor
public class AccountService {

    private final AccountRepository accountRepository;
    private static SecureRandom secureRandom=new SecureRandom();

    public AccountResponse createAccount(CreateAccountRequest request) {

        log.info("Initiating Account Creation for: {}",request.getEmail());

        //initial check for accountHolder existence
        if(accountRepository.existsByEmail(request.getEmail())){
            throw new RuntimeException("Account already exists for user: "+request.getEmail());
        }

        UserAccount userAccount = UserAccount.builder()
                .accountHolderName(request.getAccountHolderName())
                .email(request.getEmail())
                .phoneNumber(request.getPhone())
                .accountType(AccountType.valueOf(request.getAccountType()))
                .accountStatus(AccountStatus.ACTIVE)
                .balance(request.getInitialDeposit())
                .accountNumber(generateAccountNumber())
                .dailyTransactionLimit(determineDailyTransactionLimit(AccountType.valueOf(request.getAccountType())))
                .build();
        UserAccount savedUserAccount=accountRepository.save(userAccount);
        log.info("Account created successfully for: {}",savedUserAccount.getAccountNumber());

        return mapToResponse(savedUserAccount);

    }

    private String generateAccountNumber(){

        String generatedAccountNumber;
        do{

            long number= secureRandom.nextLong(1_000_000_000_000L);
            generatedAccountNumber=String.format("%012d",number);

        }while(accountRepository.existsByAccountNumber(generatedAccountNumber));

        return generatedAccountNumber;

    }

    private BigDecimal determineDailyTransactionLimit(AccountType userAccountType){
        return switch(userAccountType){
            case SAVINGS->{
                yield new BigDecimal("100000");
            }
            case CURRENT, FIXED_DEPOSIT ->{
                yield new BigDecimal("500000");
            }
            default->{
                throw new RuntimeException("Account Type is invalid");
            }
        };
    }

    private AccountResponse mapToResponse(UserAccount savedUserAccount){

        return AccountResponse.builder()
                .id(savedUserAccount.getId())
                .accountHolderName(savedUserAccount.getAccountHolderName())
                .accountNumber(savedUserAccount.getAccountNumber())
                .email(savedUserAccount.getEmail())
                .phoneNumber(savedUserAccount.getPhoneNumber())
                .accountType(savedUserAccount.getAccountType())
                .accountStatus(savedUserAccount.getAccountStatus())
                .balance(savedUserAccount.getBalance())
                .dailyTransactionLimit(savedUserAccount.getDailyTransactionLimit())
                .createdAt(savedUserAccount.getCreatedAt())
                .build();

    }

    public AccountResponse getAccountDetails(String accountNumber) {

        UserAccount userAccount=accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(() -> new RuntimeException("Account not found."));
        return mapToResponse(userAccount);

    }

    public BigDecimal getAccountBalance(String accountNumber) {

        UserAccount userAccount=accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(() -> new RuntimeException("Account not found."));
        return userAccount.getBalance();

    }

    /*
    * Called by Fraud Detection Service via Kafka
    * @Param accountNumber
    * */
    public void blockAccount(String accountNumber) {

        log.info("Suspicious Activity Detected, blocking account: {}",accountNumber);
        UserAccount userAccount=accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(() -> new RuntimeException("Account not found."));
        userAccount.setAccountStatus(AccountStatus.BLOCKED);
        accountRepository.save(userAccount);
        log.info("Account: {}, blocked successfully.",accountNumber);

    }

    /*
    * Deduces amount from sender's account
    * Called by Transaction Service
    * @Param accountNumber
    * @Param amount
    * */
    public void deductAccountBalance(String accountNumber, BigDecimal amount) {

        log.info("Deducing Balance {} from account: {}",amount,accountNumber);
        UserAccount userAccount=accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(() -> new RuntimeException("Account not found."));
        if(userAccount.getAccountStatus() != AccountStatus.ACTIVE){
            throw new RuntimeException("Account: "+accountNumber+" is not active.");
        }

        if(userAccount.getBalance().compareTo(amount) < 0){
            throw new RuntimeException("Insufficient funds in account: "+accountNumber);
        }
        userAccount.setBalance(userAccount.getBalance().subtract(amount));
        accountRepository.save(userAccount);
        log.info("Balance updated. Available Balance: {}",userAccount.getBalance());

    }

    /**
     * Credit Balance
     * Called by Transaction Service via Kafka
     * @param accountNumber
     * @param amount
     */
    public void creditAccountBalance(String accountNumber, BigDecimal amount) {

        log.info("Crediting amount: {} to account: {}",amount,accountNumber);
        UserAccount userAccount=accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(() -> new RuntimeException("Account not found."));
        if(userAccount.getAccountStatus() != AccountStatus.ACTIVE){
            throw new RuntimeException("Account: "+accountNumber+" is not active.");
        }
        userAccount.setBalance(userAccount.getBalance().add(amount));
        accountRepository.save(userAccount);
        log.info("Balance Credited. Available Balance: {}",userAccount.getBalance());

    }

}
