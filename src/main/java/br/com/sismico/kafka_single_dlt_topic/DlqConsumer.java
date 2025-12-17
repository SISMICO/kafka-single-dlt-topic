package br.com.sismico.kafka_single_dlt_topic;

import br.com.sismico.kafka_single_dlt_topic.config.DlqRouter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class DlqConsumer {
    private static final Logger log = LoggerFactory.getLogger(DlqConsumer.class);
    private final DlqRouter dlqRouter;

    public DlqConsumer(DlqRouter dlqRouter) {
        this.dlqRouter = dlqRouter;
    }

    @KafkaListener(topics = "kafka-topic-dlq", groupId = "group_id", containerFactory = "kafkaListenerContainerFactory")
    public void consumeDlq(Object message) {
        log.info("Consumed message from dlq: {}", message);
        dlqRouter.route(message);
    }
}
