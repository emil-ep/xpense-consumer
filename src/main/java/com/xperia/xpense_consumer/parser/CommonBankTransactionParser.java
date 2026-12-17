package com.xperia.xpense_consumer.parser;

import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.Locale;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Parses common UPI transaction notifications into a bank-independent model. */
@Component
public class CommonBankTransactionParser {

    private static final Pattern AMOUNT = Pattern.compile(
            "\\b(?:INR|Rs\\.?)\\s*([0-9][0-9,]*(?:\\.[0-9]{1,2})?)",
            Pattern.CASE_INSENSITIVE);
    private static final Pattern DIRECTION = Pattern.compile("\\b(debited|credited)\\b", Pattern.CASE_INSENSITIVE);
    private static final Pattern UPI_CUE = Pattern.compile("\\bUPI\\b|\\bVPA\\b", Pattern.CASE_INSENSITIVE);
    private static final Pattern ACCOUNT_SUFFIX = Pattern.compile(
            "(?:account\\s+ending(?:\\s+in)?\\s+|A/c\\s+(?:X{2,}|\\*{2,})?)(\\d{4})\\b",
            Pattern.CASE_INSENSITIVE);
    private static final Pattern VPA = Pattern.compile(
            "\\bVPA\\s+([\\w*.+-]+@[\\w.-]+)", Pattern.CASE_INSENSITIVE);
    private static final Pattern PARENTHETICAL_COUNTERPARTY = Pattern.compile(
            "\\bVPA\\s+[^\\s(]+\\s*\\(([^)]+)\\)", Pattern.CASE_INSENSITIVE);
    private static final Pattern PARENTHETICAL_NAME = Pattern.compile("\\(([^)]+)\\)");
    private static final Pattern TO_COUNTERPARTY = Pattern.compile(
            "\\b(?:transaction\\s+)?to\\s+(.+?)(?=\\s+on\\s+\\d{1,2}[-/]\\d{1,2}|"
                    + "\\s+(?:UPI\\s+)?(?:transaction\\s+)?(?:reference|ref(?:erence)?\\s*(?:no|number))\\b|[.;\\n]|$)",
            Pattern.CASE_INSENSITIVE | Pattern.DOTALL);
    private static final Pattern DATE = Pattern.compile(
            "\\b(?:on\\s+)?(\\d{1,2}[-/]\\d{1,2}[-/]\\d{2,4})\\b", Pattern.CASE_INSENSITIVE);
    private static final Pattern REFERENCE = Pattern.compile(
            "\\b(?:UPI\\s+)?(?:transaction\\s+)?(?:reference|ref(?:erence)?\\s*(?:no|number))"
                    + "\\.?\\s*(?:is|:|#)?\\s*([A-Z0-9]{8,})\\b",
            Pattern.CASE_INSENSITIVE);
    private static final String SHORT_YEAR_DASH_FORMAT = "d-M-yy";
    private static final String LONG_YEAR_DASH_FORMAT = "d-M-yyyy";
    private static final String SHORT_YEAR_SLASH_FORMAT = "d/M/yy";
    private static final String LONG_YEAR_SLASH_FORMAT = "d/M/yyyy";
    private static final DateTimeFormatter SHORT_YEAR_DASH = DateTimeFormatter.ofPattern(SHORT_YEAR_DASH_FORMAT, Locale.ENGLISH);
    private static final DateTimeFormatter LONG_YEAR_DASH = DateTimeFormatter.ofPattern(LONG_YEAR_DASH_FORMAT, Locale.ENGLISH);
    private static final DateTimeFormatter SHORT_YEAR_SLASH = DateTimeFormatter.ofPattern(SHORT_YEAR_SLASH_FORMAT, Locale.ENGLISH);
    private static final DateTimeFormatter LONG_YEAR_SLASH = DateTimeFormatter.ofPattern(LONG_YEAR_SLASH_FORMAT, Locale.ENGLISH);

    /** Returns empty when the content is not a supported UPI debit/credit notification. */
    public Optional<ParsedBankTransaction> parse(String message) {
        if (message == null || message.isBlank()) {
            return Optional.empty();
        }

        String normalizedMessage = normalizeMessage(message);
        if (!isUpiMessage(normalizedMessage)) {
            return Optional.empty();
        }

        Matcher amountMatcher = AMOUNT.matcher(normalizedMessage);
        Matcher directionMatcher = DIRECTION.matcher(normalizedMessage);
        if (!amountMatcher.find() || !directionMatcher.find()) {
            return Optional.empty();
        }

        try {
            String dateText = findGroup(DATE, normalizedMessage, 1).orElse(null);
            String reference = findGroup(REFERENCE, normalizedMessage, 1).orElse(null);
            String vpa = findGroup(VPA, normalizedMessage, 1).orElse(null);
            String counterparty = findCounterparty(normalizedMessage);

            return Optional.of(new ParsedBankTransaction(
                    new BigDecimal(amountMatcher.group(1).replace(",", "")),
                    "INR",
                    "debited".equalsIgnoreCase(directionMatcher.group(1))
                            ? ParsedBankTransaction.Direction.DEBIT
                            : ParsedBankTransaction.Direction.CREDIT,
                    findGroup(ACCOUNT_SUFFIX, normalizedMessage, 1).orElse(null),
                    vpa,
                    counterparty,
                    dateText == null ? null : parseDate(dateText),
                    reference,
                    createDescription(vpa, counterparty, reference)));
        } catch (NumberFormatException | DateTimeParseException ex) {
            return Optional.empty();
        }
    }

    private static boolean isUpiMessage(String message) {
        return UPI_CUE.matcher(message).find();
    }

    private static String normalizeMessage(String message) {
        return message
                .replaceAll("(?i)<br\\s*/?>|</(?:p|div|tr|td|li)>", " ")
                .replaceAll("(?s)<[^>]+>", " ")
                .replaceAll("(?i)&nbsp;|&#(?:0*32|x0*20);|&#(?:0*160|x0*a0);", " ")
                .replace('\u00A0', ' ')
                .replaceAll("\\\\(?=\\*)", "");
    }

    private static Optional<String> findGroup(Pattern pattern, String message, int group) {
        Matcher matcher = pattern.matcher(message);
        return matcher.find() ? Optional.of(matcher.group(group).trim()) : Optional.empty();
    }

    private static String findCounterparty(String message) {
        Optional<String> merchant = findGroup(PARENTHETICAL_COUNTERPARTY, message, 1);
        if (merchant.isPresent()) {
            return merchant.get();
        }

        Optional<String> parentheticalName = findGroup(PARENTHETICAL_NAME, message, 1);
        if (parentheticalName.isPresent()) {
            return parentheticalName.get();
        }

        return findGroup(TO_COUNTERPARTY, message, 1)
                .map(value -> value.replaceFirst("(?i)^VPA\\s+", "").trim())
                .orElse(null);
    }

    private static String createDescription(String vpa, String counterparty, String reference) {
        String merchant = counterparty == null ? "UPI TRANSACTION" : counterparty.trim().toUpperCase(Locale.ENGLISH);
        String normalizedVpa = vpa == null ? "UNKNOWN VPA" : vpa.toUpperCase(Locale.ENGLISH);
        String transactionReference = reference == null ? "UNKNOWN" : reference;

        return "UPI-" + merchant + "-" + normalizedVpa + "-" + transactionReference;
    }

    private static LocalDate parseDate(String value) {
        boolean slashSeparated = value.contains("/");
        boolean fourDigitYear = value.substring(value.lastIndexOf(slashSeparated ? '/' : '-') + 1).length() == 4;
        DateTimeFormatter formatter = slashSeparated
                ? (fourDigitYear ? LONG_YEAR_SLASH : SHORT_YEAR_SLASH)
                : (fourDigitYear ? LONG_YEAR_DASH : SHORT_YEAR_DASH);
        return LocalDate.parse(value, formatter);
    }
}
