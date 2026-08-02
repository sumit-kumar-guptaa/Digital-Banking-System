package com.banking.transaction_service.entity;

/**
 * Pending -> processing -> compleated (clean transaction)
 *                       -> pending_verification (suspisious detected)
 *                                -> compleated (verified)
 *                                -> flagged (SAGA REFUND)
 *                        -> FAILED
 *                        -> FLAGGED
 */
public enum TransactionStatus {

    PENDING,
    PROCESSING,
    COMPLETED,
    PENDING_VERIFICATION,
    FLAGGED,
    FAILED
}
