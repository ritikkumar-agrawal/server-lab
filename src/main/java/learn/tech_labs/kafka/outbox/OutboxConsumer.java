package learn.tech_labs.kafka.outbox;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@Profile("kafka-a")
public class OutboxConsumer {

	private static final Logger log = LoggerFactory.getLogger(OutboxConsumer.class);

	@KafkaListener(topics = OutboxConfig.TOPIC, groupId = "java-outbox-logger")
	public void consume(ConsumerRecord<String, String> record) {
		log.info("Outbox event: key={} value={} partition={} offset={}",
				record.key(), record.value(), record.partition(), record.offset());
	}
}
