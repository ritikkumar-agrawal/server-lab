package learn.tech_labs.kafka.outbox;

import learn.tech_labs.kafka.database.Product;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.persistence.autoconfigure.EntityScan;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.scheduling.annotation.EnableScheduling;

@Configuration
@Profile("kafka-a")
@EntityScan(basePackageClasses = {Product.class, PriceOutbox.class})
@EnableScheduling
public class OutboxConfig {

	public static final String TOPIC = "java-outbox-prices";

	@Bean
	NewTopic outboxPrices() {
		return TopicBuilder.name(TOPIC).partitions(3).replicas(1).build();
	}
}
