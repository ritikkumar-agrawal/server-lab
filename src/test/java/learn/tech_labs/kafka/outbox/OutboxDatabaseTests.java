package learn.tech_labs.kafka.outbox;

import java.math.BigDecimal;
import java.time.Duration;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.transaction.PlatformTransactionManager;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;

@SpringBootTest(properties = "spring.datasource.url=${SHOP_TEST_DB_URL:jdbc:postgresql://localhost:5433/shop_java_tests}")
@ActiveProfiles("kafka-a")
@EmbeddedKafka(partitions = 3, bootstrapServersProperty = "spring.kafka.bootstrap-servers")
@DirtiesContext
@EnabledIfEnvironmentVariable(named = "SHOP_INTEGRATION_TESTS", matches = "true")
class OutboxDatabaseTests {

	@Autowired
	private OutboxPriceService service;

	@Autowired
	private JdbcTemplate jdbc;

	@Autowired
	private PlatformTransactionManager transactions;

	@MockitoSpyBean
	private OutboxConsumer consumer;

	@Test
	void transactionRollbackCreatesNeitherPriceChangeNorEventThenCommitIsPublished() throws Exception {
		long id = 900001;
		jdbc.update("INSERT INTO products (id,name,price) VALUES (?, 'Outbox test', 500.00)", id);
		try {
			var transaction = new TransactionTemplate(transactions);
			transaction.executeWithoutResult(status -> {
				service.changePrice(id, new BigDecimal("123.00"));
				status.setRollbackOnly();
			});
			assertEquals(new BigDecimal("500.00"), jdbc.queryForObject(
					"SELECT price FROM products WHERE id=?", BigDecimal.class, id));
			assertEquals(0, jdbc.queryForObject(
					"SELECT count(*) FROM price_outbox WHERE product_id=?", Integer.class, id));

			var event = service.changePrice(id, new BigDecimal("450.00"));
			verify(consumer, timeout(20000)).consume(argThat(record ->
					record.key().equals(Long.toString(id))
							&& record.value().contains("\"eventId\":" + event.eventId())
							&& record.value().contains("\"price\":450.00")));
			long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
			while (!Boolean.TRUE.equals(jdbc.queryForObject(
					"SELECT published FROM price_outbox WHERE id=?", Boolean.class, event.eventId()))
					&& System.nanoTime() < deadline) {
				Thread.sleep(50);
			}
			assertEquals(Boolean.TRUE, jdbc.queryForObject(
					"SELECT published FROM price_outbox WHERE id=?", Boolean.class, event.eventId()));
			assertEquals(new BigDecimal("450.00"), jdbc.queryForObject(
					"SELECT price FROM products WHERE id=?", BigDecimal.class, id));
		}
		finally {
			jdbc.update("DELETE FROM price_outbox WHERE product_id=?", id);
			jdbc.update("DELETE FROM products WHERE id=?", id);
		}
	}
}
