package com.xperia.xpense_consumer.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.xperia.xpense_consumer.parser.GmailMessageBodyExtractor;
import com.xperia.xpense_consumer.parser.CommonBankTransactionParser;
import com.xperia.xpense_consumer.parser.ParsedBankTransaction;
import jakarta.annotation.PostConstruct;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;
import org.xperia.client.GoogleClient;
import org.xperia.client.InternalClient;
import org.xperia.kafka.XpenseProducer;
import org.xperia.models.SharedExpenseModel;
import org.xperia.models.UserOauthToken;
import org.xperia.models.XpenseKafkaTopics;

import java.time.Duration;
import java.util.Collections;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * This consumer consumes the message Id from the xpense-scheduler to extract the mail message.
 * Once the message is extracted from Google (now) , a new SharedExpenseModel is generated (to comply with Xpense-tracker model)
 * and then pushed to a new topic XpenseKafkaTopics.MAIL_EXPENSE
 * The consumer for XpenseKafkaTopics.MAIL_EXPENSE would consume this message and then push to Xpense tracker system
 */
@Component
public class MailMessageIdConsumer {

    private static final Logger LOGGER = LoggerFactory.getLogger(MailMessageIdConsumer.class);
    private final ExecutorService executorService = Executors.newSingleThreadExecutor();
    private final GoogleClient googleClient;
    private final InternalClient internalClient;
    private final Properties consumerProperties;
    private final ObjectMapper objectMapper;
    private final CommonBankTransactionParser transactionParser;
    private KafkaConsumer<String, String> consumer;
    private volatile boolean running = true;
    private final XpenseProducer<String, SharedExpenseModel> kafkaProducer;

    @Autowired
    public MailMessageIdConsumer(@Qualifier("kafkaConsumerProperties")Properties kafkaConsumerProperties,
                                 GoogleClient googleClient,
                                 InternalClient internalClient,
                                 ObjectMapper objectMapper,
                                 CommonBankTransactionParser transactionParser,
                                 @Qualifier("mailExpenseDetailProducer") XpenseProducer<String, SharedExpenseModel> kafkaProducer) {
        this.consumerProperties = kafkaConsumerProperties;
        this.googleClient = googleClient;
        this.internalClient = internalClient;
        this.objectMapper = objectMapper;
        this.transactionParser = transactionParser;
        this.kafkaProducer = kafkaProducer;
    }


    @PostConstruct
    public void start() {
        this.consumer = new KafkaConsumer<>(consumerProperties);
        this.consumer.subscribe(Collections.singleton(XpenseKafkaTopics.MAIL_MESSAGE_ID.getName()));

        //TODO Keep a cache for storing user access token based on userId, we don't want to call xpense tracker everytime
        this.executorService.submit(() -> {
            try {
                while (running) {
                    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
                    for (ConsumerRecord<String, String> record : records) {
                        String messageId = record.value();
                        String userId = record.key();
                        UserOauthToken token = this.internalClient.findUserAuthToken(userId);
                        if (token == null) {
                            LOGGER.debug("Not able to find oauth associated to user : {}", userId);
                            continue;
                        }
                        String message = this.googleClient.getMessage(token.getAccessToken(), messageId);
                        var messageJson = this.objectMapper.readTree(message);
                        String body = GmailMessageBodyExtractor.extractText(messageJson);
                        Optional<ParsedBankTransaction> parsedBankTransaction = this.transactionParser.parse(body);
                        if (parsedBankTransaction.isPresent()) {
                            SharedExpenseModel expense = getSharedExpenseModel(parsedBankTransaction.get(), userId);
                            kafkaProducer.send(XpenseKafkaTopics.MAIL_EXPENSE.getName(), messageId, expense);
                            LOGGER.debug("Parsed UPI transaction from message {}", messageId);
                        } else {
                            LOGGER.debug("Message {} did not match a supported UPI transaction format", messageId);
                        }
                    }
                }
            } catch (Exception ex) {
                LOGGER.error("Error while consuming message : {}", ex.getMessage());
            } finally {
                LOGGER.info("Shutting down MailMessageIdConsumer due to exception. Setting running to false");
                shutdown();
            }
        });
    }

    private static SharedExpenseModel getSharedExpenseModel(ParsedBankTransaction transaction, String userId) {
        return new SharedExpenseModel(
                transaction.transactionDate().toString(),
                "Empty for now",
                transaction.referenceNumber(),
                transaction.direction() == ParsedBankTransaction.Direction.DEBIT ? transaction.amount().doubleValue() : null,
                transaction.direction() == ParsedBankTransaction.Direction.CREDIT ? transaction.amount().doubleValue() : null,
                0.0,
                "test",
                userId,
                transaction.accountLast4()
        );
    }

    private void shutdown() {
        this.running = false;
        this.kafkaProducer.close();
        this.executorService.shutdown();
    }
}
