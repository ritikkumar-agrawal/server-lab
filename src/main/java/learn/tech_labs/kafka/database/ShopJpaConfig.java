package learn.tech_labs.kafka.database;

import javax.sql.DataSource;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.jdbc.autoconfigure.DataSourceProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.core.env.Environment;

@Configuration
@Profile({"kafka-a", "kafka-b"})
@EnableConfigurationProperties(DataSourceProperties.class)
public class ShopJpaConfig {

	@Bean
	DataSource shopDataSource(DataSourceProperties properties, Environment environment) {
		if (environment.matchesProfiles("kafka-a") && environment.matchesProfiles("kafka-b")) {
			throw new IllegalStateException("Run kafka-a or kafka-b, not both at once");
		}
		return properties.initializeDataSourceBuilder().build();
	}
}
