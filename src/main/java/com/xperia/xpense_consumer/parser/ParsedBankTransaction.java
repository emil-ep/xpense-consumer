package com.xperia.xpense_consumer.parser;

import java.math.BigDecimal;
import java.time.LocalDate;

/** Normalized transaction fields extracted from a bank notification. */
public record ParsedBankTransaction(
        BigDecimal amount,
        String currency,
        Direction direction,
        String accountLast4,
        String vpa,
        String counterparty,
        LocalDate transactionDate,
        String referenceNumber,
        String description) {

    public enum Direction {
        DEBIT,
        CREDIT
    }
}
