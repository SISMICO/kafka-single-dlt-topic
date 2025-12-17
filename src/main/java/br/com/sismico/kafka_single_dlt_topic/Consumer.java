package br.com.sismico.kafka_single_dlt_topic;

import br.com.sismico.kafka_single_dlt_topic.config.DlqMessageHandler;
import br.com.sismico.kafka_single_dlt_topic.dtos.FirstMessage;
import br.com.sismico.kafka_single_dlt_topic.dtos.SecondMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class Consumer {
    private static final Logger log = LoggerFactory.getLogger(Consumer.class);

    @KafkaListener(topics = "kafka-topic-first", groupId = "group_id", containerFactory = "kafkaListenerContainerFactory")
    @DlqMessageHandler(discriminatorField = "name")
    public void consumeFirstMessage(FirstMessage message) {
        log.info("Consumed message from kafka-topic-first: {}", message);
    }

    @KafkaListener(topics = "kafka-topic-second", groupId = "group_id", containerFactory = "kafkaListenerContainerFactory")
    @DlqMessageHandler(discriminatorField = "telephone")
    public void consumeSecondMessage(SecondMessage message) {
        log.info("Consumed message from kafka-topic-second: {}", message);
    }
}
