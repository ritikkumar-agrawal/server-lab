package learn.tech_labs.kafka.embeddedcdc;

import java.nio.file.Path;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.ObjectMapper;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.*;

@SpringBootTest(properties = {
		"spring.datasource.url=${SHOP_TEST_DB_URL:jdbc:postgresql://localhost:5433/shop_java_tests}",
		"embedded-cdc.database=shop_java_tests",
		"embedded-cdc.slot=java_shop_test_products"
})
@ActiveProfiles("kafka-b")
@EmbeddedKafka(partitions = 3, bootstrapServersProperty = "spring.kafka.bootstrap-servers")
@DirtiesContext
@EnabledIfEnvironmentVariable(named = "SHOP_INTEGRATION_TESTS", matches = "true")
class EmbeddedCdcDatabaseTests {

	@TempDir
	static Path checkpoints;

	@DynamicPropertySource
	static void checkpoints(DynamicPropertyRegistry registry) {
		registry.add("embedded-cdc.offset-file", () -> checkpoints.resolve("offsets.dat").toString());
	}

	@Autowired
	private JdbcTemplate jdbc;

	@Autowired
	private PlatformTransactionManager transactions;

	@Autowired
	private EmbeddedCdcEngine engine;

	@Autowired
	private ObjectMapper json;

	@MockitoSpyBean
	private EmbeddedCdcConsumer consumer;

	@Test
	void capturesSnapshotAndCommittedSqlChangesButNotRollback() {
		verify(consumer, timeout(30000)).consume(argThat(record -> record.value() != null
				&& json.readTree(record.value()).path("op").asText().equals("r")));
		assertTrue(engine.isRunning());
		long id = 900002;
		try {
			jdbc.update("INSERT INTO products (id,name,price) VALUES (?, 'CDC test', 999.00)", id);
			jdbc.update("UPDATE products SET price=799.00 WHERE id=?", id);
			new TransactionTemplate(transactions).executeWithoutResult(status -> {
				jdbc.update("UPDATE products SET price=1.00 WHERE id=?", id);
				status.setRollbackOnly();
			});
			jdbc.update("DELETE FROM products WHERE id=?", id);

			verify(consumer, timeout(20000)).consume(argThat(record -> record.value() != null
					&& json.readTree(record.key()).path("id").asLong() == id
					&& json.readTree(record.value()).path("op").asText().equals("c")));
			verify(consumer, timeout(20000)).consume(argThat(record -> record.value() != null
					&& json.readTree(record.key()).path("id").asLong() == id
					&& json.readTree(record.value()).path("before").path("price").asText().equals("999.00")
					&& json.readTree(record.value()).path("after").path("price").asText().equals("799.00")));
			verify(consumer, timeout(20000)).consume(argThat(record -> record.value() != null
					&& json.readTree(record.key()).path("id").asLong() == id
					&& json.readTree(record.value()).path("op").asText().equals("d")
					&& json.readTree(record.value()).path("before").path("price").asText().equals("799.00")));
			verify(consumer, timeout(20000)).consume(argThat(record -> record.value() == null
					&& json.readTree(record.key()).path("id").asLong() == id));
			verify(consumer, never()).consume(argThat(record -> record.value() != null
					&& json.readTree(record.key()).path("id").asLong() == id
					&& json.readTree(record.value()).path("after").path("price").asText().equals("1.00")));
		}
		finally {
			jdbc.update("DELETE FROM products WHERE id=?", id);
		}
	}
}
