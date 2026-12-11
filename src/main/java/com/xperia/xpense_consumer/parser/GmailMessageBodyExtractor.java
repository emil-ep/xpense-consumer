package com.xperia.xpense_consumer.parser;

import com.fasterxml.jackson.databind.JsonNode;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;

/** Extracts decoded text bodies from Gmail's nested MIME message payload. */
public final class GmailMessageBodyExtractor {

    private GmailMessageBodyExtractor() {}

    public static String extractText(JsonNode message) {
        JsonNode payload = message == null ? null : message.path("payload");
        List<String> plainTextParts = new ArrayList<>();
        List<String> htmlParts = new ArrayList<>();
        collectParts(payload, plainTextParts, htmlParts);

        if (!plainTextParts.isEmpty()) {
            return String.join("\n", plainTextParts);
        }
        return htmlParts.stream()
                .map(GmailMessageBodyExtractor::htmlToText)
                .reduce((left, right) -> left + "\n" + right)
                .orElse("");
    }

    private static void collectParts(JsonNode part, List<String> plainTextParts, List<String> htmlParts) {
        if (part == null || part.isMissingNode() || part.isNull()) {
            return;
        }

        String mimeType = part.path("mimeType").asText("");
        String data = part.path("body").path("data").asText("");
        if (!data.isBlank()) {
            String decoded = decode(data);
            if (mimeType.equalsIgnoreCase("text/plain")) {
                plainTextParts.add(decoded);
            } else if (mimeType.equalsIgnoreCase("text/html")) {
                htmlParts.add(decoded);
            }
        }

        JsonNode children = part.path("parts");
        if (children.isArray()) {
            children.forEach(child -> collectParts(child, plainTextParts, htmlParts));
        }
    }

    private static String decode(String data) {
        try {
            return new String(Base64.getUrlDecoder().decode(data), StandardCharsets.UTF_8);
        } catch (IllegalArgumentException ignored) {
            return "";
        }
    }

    private static String htmlToText(String html) {
        return html.replaceAll("(?is)<(script|style)[^>]*>.*?</\\1>", " ")
                .replaceAll("(?i)<br\\s*/?>|</p>|</div>", "\n")
                .replaceAll("(?s)<[^>]+>", " ")
                .replace("&nbsp;", " ")
                .replace("&amp;", "&")
                .replace("&lt;", "<")
                .replace("&gt;", ">")
                .replace("&quot;", "\"")
                .replace("&#39;", "'");
    }
}
