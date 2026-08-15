package com.banking.accountservice.Repository;

import com.banking.accountservice.Entity.UserAccount;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Optional;

public interface AccountRepository extends JpaRepository<UserAccount,String> {

    Boolean existsByEmail(String accountHolderEmail);
    Boolean existsByAccountNumber(String accountNumber);
    Optional<UserAccount> findByAccountNumber(String accountNumber);

}
