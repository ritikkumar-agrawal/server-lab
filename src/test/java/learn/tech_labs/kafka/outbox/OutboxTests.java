package learn.tech_labs.kafka.outbox;

import java.math.BigDecimal;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

import jakarta.persistence.EntityManager;
import jakarta.persistence.LockModeType;
import jakarta.persistence.Query;
import jakarta.persistence.TypedQuery;
import learn.tech_labs.kafka.database.Product;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.databind.ObjectMapper;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

class OutboxTests {

	@Test
	void validatesDatabasePrecisionAndMissingProducts() {
		EntityManager entities = mock(EntityManager.class);
		var service = new OutboxPriceService(entities);
		for (BigDecimal price : new BigDecimal[] {null, new BigDecimal("-1"),
				new BigDecimal("0.001"), new BigDecimal("10000000000")}) {
			assertEquals(400, assertThrows(ResponseStatusException.class,
					() -> service.changePrice(42, price)).getStatusCode().value());
		}
		assertEquals(404, assertThrows(ResponseStatusException.class,
				() -> service.changePrice(42, BigDecimal.ZERO)).getStatusCode().value());
		verify(entities, never()).persist(any());
	}

	@Test
	void changesProductAndCreatesAnOutboxEntry() {
		EntityManager entities = mock(EntityManager.class);
		Product product = mock(Product.class);
		when(entities.find(Product.class, 42L, LockModeType.PESSIMISTIC_WRITE)).thenReturn(product);
		var result = new OutboxPriceService(entities).changePrice(42, new BigDecimal("450.00"));
		verify(product).setPrice(new BigDecimal("450.00"));
		verify(entities).persist(any(PriceOutbox.class));
		assertEquals(42, result.productId());
	}

	@Test
	void marksPublishedOnlyAfterKafkaAcknowledgement() throws Exception {
		EntityManager entities = mock(EntityManager.class);
		Query lock = mock(Query.class);
		@SuppressWarnings("unchecked")
		TypedQuery<PriceOutbox> query = mock(TypedQuery.class);
		@SuppressWarnings("unchecked")
		KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
		PriceOutbox event = spy(new PriceOutbox(42L, new BigDecimal("450.00")));
		when(entities.createNativeQuery(anyString())).thenReturn(lock);
		when(entities.createQuery(anyString(), eq(PriceOutbox.class))).thenReturn(query);
		when(query.setMaxResults(50)).thenReturn(query);
		when(query.getResultList()).thenReturn(List.of(event));
		var publisher = new OutboxPublisher(entities, kafka, new ObjectMapper());

		when(kafka.send(eq(OutboxConfig.TOPIC), eq("42"), anyString()))
				.thenReturn(CompletableFuture.failedFuture(new IllegalStateException("Broker unavailable")));
		assertThrows(ExecutionException.class, publisher::publishPending);
		verify(event, never()).markPublished();

		@SuppressWarnings("unchecked")
		SendResult<String, String> acknowledgement = mock(SendResult.class);
		when(kafka.send(eq(OutboxConfig.TOPIC), eq("42"), anyString()))
				.thenReturn(CompletableFuture.completedFuture(acknowledgement));
		publisher.publishPending();
		verify(event).markPublished();
	}
}
