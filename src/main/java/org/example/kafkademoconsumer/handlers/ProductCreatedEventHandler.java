package org.example.kafkademoconsumer.handlers;

import org.example.kafkademoconsumer.errors.NonRetryableException;
import org.example.kafkademoconsumer.models.ProcessedEventEntity;
import org.example.kafkademoconsumer.repository.ProcessedEventRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;
import org.example.kafkademocore.ProductCreatedEvent;
import org.springframework.transaction.annotation.Transactional;

@Component
@KafkaListener(topics = "product-created-events-topic") // By default, it looks for a bean named kafkaListenerContainerFactory
public class ProductCreatedEventHandler {
    private final Logger LOGGER = LoggerFactory.getLogger(this.getClass());
    private final ProcessedEventRepository processedEventRepository;

    public ProductCreatedEventHandler(
            ProcessedEventRepository processedEventRepository) {
        this.processedEventRepository = processedEventRepository;
    }

    // the handler method will be called automatically once the message
    // appears in the topic
    @Transactional // if the method throws an exception, then any changes in
    // the database will be rolled back
    @KafkaHandler // annotation used withing a Kafka listener class to handle
    // specific message types. By default, it looks for a bean named kafkaListenerContainerFactory
    public void handle(
            @Payload ProductCreatedEvent productCreatedEvent, @Header(value =
                    "messageId", required = true) String messageId) {

        LOGGER.info("RECEIVED EVENT {}", productCreatedEvent.getTitle());

        // check if this message is already in the database
        ProcessedEventEntity existingRecord =
                processedEventRepository.findByMessageId(messageId);
        if (existingRecord != null) {
            LOGGER.info("Found a duplicate message id {}", existingRecord.getMessageId());
            return;
        }

        try {
            // save a unique message ID into the database
            processedEventRepository.save(new ProcessedEventEntity(messageId,
                                                                   productCreatedEvent.getProductId()));
        } catch(DataIntegrityViolationException e) {
            throw new NonRetryableException(e);
        }
    }

}
