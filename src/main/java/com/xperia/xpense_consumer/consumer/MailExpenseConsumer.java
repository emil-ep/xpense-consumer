package com.xperia.xpense_consumer.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;
import org.xperia.client.InternalClient;
import org.xperia.models.Expense;
import org.xperia.models.SharedExpenseModel;
import org.xperia.models.XpenseKafkaTopics;

import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

//TODO do a live test. Need to understand whether an error in the expense tracker for save expense (internal controller)
//TODO propagates to here in any form and crash the consumer
@Component
public class MailExpenseConsumer {

    private static final Logger LOGGER = LoggerFactory.getLogger(MailExpenseConsumer.class);

    private final ExecutorService executorService = Executors.newSingleThreadExecutor();

    private KafkaConsumer<String, String> consumer;

    private final ObjectMapper objectMapper;

    private final Properties consumerProperties;

    private final InternalClient internalClient;

    private volatile boolean running = true;

    @Autowired
    public MailExpenseConsumer(@Qualifier("kafkaConsumerProperties") Properties kafkaConsumerProperties,
                               InternalClient internalClient) {
        this.consumerProperties = kafkaConsumerProperties;
        this.objectMapper = new ObjectMapper();
        this.internalClient = internalClient;
    }

    @PostConstruct
    public void start() {
        this.consumer = new KafkaConsumer<>(consumerProperties);
        this.consumer.subscribe(Collections.singleton(XpenseKafkaTopics.MAIL_EXPENSE.getName()));
        this.executorService.submit(() -> {
            try {
                while (running) {
                    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
                    for (ConsumerRecord<String, String> record : records) {
                        String messageId = record.key();
                        String json = record.value();
                        SharedExpenseModel model = objectMapper.readValue(json, SharedExpenseModel.class);
                        List<Expense> savedExpense = this.internalClient.saveExpense(model);
                        if (savedExpense == null || savedExpense.isEmpty()){
                            LOGGER.error("Unable to save expense for message : {}", messageId);
                            continue;
                        }
                        LOGGER.info("Saved expense for the message : {}", messageId);
                    }
                }
            } catch (Exception ex) {
                LOGGER.error("Error while consuming message : {}", ex.getMessage());
            } finally {
                LOGGER.info("Shutting down MailExpenseConsumer due to exception. Setting running to false");
                shutdown();
            }
        });
    }

    private void shutdown() {
        this.running = false;
        this.consumer.close();
        this.executorService.shutdown();
    }
}
