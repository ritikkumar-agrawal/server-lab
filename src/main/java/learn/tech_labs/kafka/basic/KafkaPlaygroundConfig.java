package learn.tech_labs.kafka.basic;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaPlaygroundConfig {

	public static final String PRICE_TOPIC = "product-price-changes";

	@Bean
	NewTopic productPriceChanges() {
		return TopicBuilder.name(PRICE_TOPIC).partitions(3).replicas(1).build();
	}
}
