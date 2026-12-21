package learn.tech_labs.kafka.embeddedcdc;

import learn.tech_labs.kafka.database.Product;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.persistence.autoconfigure.EntityScan;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
@Profile("kafka-b")
@EntityScan(basePackageClasses = Product.class)
public class EmbeddedCdcConfig {

	public static final String TOPIC = "java-cdc-products";

	@Bean
	NewTopic cdcProducts() {
		return TopicBuilder.name(TOPIC).partitions(3).replicas(1).build();
	}
}
