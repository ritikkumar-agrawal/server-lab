package learn.tech_labs.kafka.basic;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class ProductPriceConsumer {

	private static final Logger log = LoggerFactory.getLogger(ProductPriceConsumer.class);

	@KafkaListener(topics = KafkaPlaygroundConfig.PRICE_TOPIC)
	public void consume(ConsumerRecord<String, String> record) {
		log.info("Price event: productId={} price={} topic={} partition={} offset={}",
				record.key(), record.value(), record.topic(), record.partition(), record.offset());
	}
}
