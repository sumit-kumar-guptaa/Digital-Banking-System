package com.banking.transaction_service.dto;

import com.banking.transaction_service.entity.TransactionStatus;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.yaml.snakeyaml.events.Event;

import java.math.BigDecimal;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class TransactionResponse {

    private String id;
    private String senderAccountNumber;
    private String receiverAccountNumber;
    private BigDecimal amount;
    private String type;
    private String status;
    private String description;
    private String failureReason;
    private String referenceNumber;
    private String createdAt;
    private String completedAt;


}