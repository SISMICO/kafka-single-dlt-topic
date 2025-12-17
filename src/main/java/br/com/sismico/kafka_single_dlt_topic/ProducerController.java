package br.com.sismico.kafka_single_dlt_topic;

import br.com.sismico.kafka_single_dlt_topic.dtos.FirstMessage;
import br.com.sismico.kafka_single_dlt_topic.dtos.SecondMessage;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/produce")
public class ProducerController {

    private final KafkaTemplate<String, Object> kafkaTemplate;
    
    public ProducerController(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    @PostMapping("/first")
    public void produceFirst(@RequestBody FirstMessage message) {
        kafkaTemplate.send("kafka-topic-first", message);
    }

    @PostMapping("/second")
    public void produceSecond(@RequestBody SecondMessage message) {
        kafkaTemplate.send("kafka-topic-second", message);
    }

    @PostMapping("/dlq")
    public void produceDlq(@RequestBody Object message) {
        kafkaTemplate.send("kafka-topic-dlq", message);
    }
}
