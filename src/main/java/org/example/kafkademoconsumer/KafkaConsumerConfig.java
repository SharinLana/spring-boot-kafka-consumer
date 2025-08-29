package org.example.kafkademoconsumer;

import org.springframework.kafka.support.serializer.JsonSerializer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.example.kafkademoconsumer.errors.NonRetryableException;
import org.example.kafkademoconsumer.errors.RetryableException;
import org.example.kafkademocore.ProductCreatedEvent;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.util.backoff.FixedBackOff;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class KafkaConsumerConfig {

    @Autowired
    private Environment environment;

    // method that creates Kafka consumer object
    @Bean
    public ConsumerFactory<String, ProductCreatedEvent> consumerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                   environment.getProperty(
                           "spring.kafka.consumer.bootstrap-servers"));
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                   StringDeserializer.class);
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                   ErrorHandlingDeserializer.class); // this property will
        // catch any error deserialization exceptions
        config.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS,
                   JsonDeserializer.class); // the actual deserialization
        // should be done in this property, using JsonDeserializer
        config.put(ConsumerConfig.GROUP_ID_CONFIG,
                   environment.getProperty("spring.kafka.consumer.group-id"));
        config.put(JsonDeserializer.TRUSTED_PACKAGES,
                   environment.getProperty(
                           "spring.kafka.consumer.properties.spring.json" +
                           ".trusted.packages"));
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
                   environment.getProperty("spring.kafka.consumer" +
                                           ".auto-offset-reset"));

        return new DefaultKafkaConsumerFactory<>(config,
                                                 new StringDeserializer(),
                                                 new JsonDeserializer<>(
                                                         ProductCreatedEvent.class));
    }

    // method that is responsible for receiving messages from kafka topic and
    // invoking the handler method for it
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String,
            ProductCreatedEvent> kafkaListenerContainerFactory(
            ConsumerFactory<String, ProductCreatedEvent> consumerFactory,
            KafkaTemplate<String, Object> kafkaTemplate) {

        DefaultErrorHandler errorHandler =
                new DefaultErrorHandler(
                        new DeadLetterPublishingRecoverer(kafkaTemplate),
                        new FixedBackOff(5000, 3)); // retry in 5000 ms, no
        // more than 3 times
        errorHandler.addNotRetryableExceptions(NonRetryableException.class);
        errorHandler.addNotRetryableExceptions(RetryableException.class);

        ConcurrentKafkaListenerContainerFactory<String, ProductCreatedEvent> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.setCommonErrorHandler(errorHandler);

        return factory;
    }

    // method configures a kafkaTemplate object to send the failed messages
    // to a Dead Letter Topic
    @Bean
    public KafkaTemplate<String, Object> kafkaTemplate(
            ProducerFactory<String, Object> producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }

    // as long as we are using the ProducerFactory object in the previous
    // method, we need to create it:
    @Bean
    public ProducerFactory<String, Object> producerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
                   environment.getProperty(
                           "spring.kafka.consumer.bootstrap-servers"));
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                   JsonSerializer.class);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                   StringSerializer.class);

        return new DefaultKafkaProducerFactory<>(config);
    }

}
