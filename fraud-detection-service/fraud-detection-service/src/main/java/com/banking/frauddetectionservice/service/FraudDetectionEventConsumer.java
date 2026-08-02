package com.banking.frauddetectionservice.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.util.Map;

@Slf4j
@Service
@RequiredArgsConstructor
public class FraudDetectionEventConsumer {

    private final FraudDetectionService fraudDetectionService;

    /**
     * Listens to Transaction.INITIATED TOPIC
     * Every Transaction goes from fraud check before completeing. 
     * @param payload
     */

    @KafkaListener(topics = "transaction-initiated", groupId = "fraud-detection-group")
    public void consumeTransactionInitiated(
            @Payload Map<String, Object> payload) {

        log.info("Received transaction for fraud check : {}",
                payload.get("transactionId"));

        try {
            fraudDetectionService.checkTransaction(payload);

        }
        catch (Exception e) {
            log.error("Error processing transaction for fraud check: {}", e.getMessage());
        }
    }
}
