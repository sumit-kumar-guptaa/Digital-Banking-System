package com.banking.accountservice.service;

import lombok.AllArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.Map;

@Service
@Slf4j
@AllArgsConstructor
public class AccountEventConsumer {

    private final AccountService accountService;

    /**
     * Consume Transaction Completed Event from kafka
     * Credits Receiver Amount
     * @param payload
     */
    @KafkaListener(topics = "transaction-completed")
    public void consumeTransactionCompleated (
            @Payload Map<String, Object> payload) {
        try {

            String receiverAccount = (String) payload.get("receiverAccount");
            BigDecimal amount = new BigDecimal(payload.get("amount").toString());

            log.info("Transaction completed for account: {}, amount: {}", receiverAccount, amount);
            accountService.creditBalance(receiverAccount, amount);
        }

        catch (Exception e) {
            log.error("Error Crediting account: {}", e.getMessage());

        }
    }


    /**
     * Consume fraud.detected event from kafka
     * Blocks the flagged account.
     * @param payload
     */
    @KafkaListener(topics = "fraud.detected")
    public void consumeFraudDetected
            (@Payload Map<String, Object> payload) {

        try {

            String accountNumber = (String) payload.get("accountNumber");
            log.info("Fraud detected - blocking account: {}", accountNumber);

            accountService.blockAccount(accountNumber);

        }
        catch (Exception e) {
            log.error("Error handling fraud detection: {}", e.getMessage());
        }
    }
}
