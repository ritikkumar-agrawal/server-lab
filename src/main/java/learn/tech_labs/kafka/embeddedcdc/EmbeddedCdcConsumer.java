package learn.tech_labs.kafka.embeddedcdc;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@Profile("kafka-b")
public class EmbeddedCdcConsumer {

	private static final Logger log = LoggerFactory.getLogger(EmbeddedCdcConsumer.class);

	@KafkaListener(topics = EmbeddedCdcConfig.TOPIC, groupId = "java-cdc-logger")
	public void consume(ConsumerRecord<String, String> record) {
		log.info("Embedded CDC event: key={} value={} partition={} offset={}",
				record.key(), record.value(), record.partition(), record.offset());
	}
}
