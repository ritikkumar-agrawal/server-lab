package learn.tech_labs.kafka;

import java.math.BigDecimal;
import java.util.concurrent.TimeUnit;

import learn.tech_labs.kafka.basic.KafkaPlaygroundConfig;
import learn.tech_labs.kafka.basic.ProductPriceConsumer;
import learn.tech_labs.kafka.basic.ProductPriceController;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.web.server.ResponseStatusException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.inOrder;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.asyncDispatch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("kafka")
@DirtiesContext
@EmbeddedKafka(partitions = 3, topics = KafkaPlaygroundConfig.PRICE_TOPIC,
		bootstrapServersProperty = "spring.kafka.bootstrap-servers")
class KafkaPlaygroundTests {

	@Autowired
	private ProductPriceController controller;

	@Autowired
	private MockMvc mvc;

	@MockitoSpyBean
	private ProductPriceConsumer consumer;

	@Test
	void publishesAndConsumesPricesInOrderForTheSameProduct() throws Exception {
		var first = controller.changePrice("product-42",
				new ProductPriceController.PriceChange(new BigDecimal("500.00"))).get(15, TimeUnit.SECONDS);
		var second = controller.changePrice("product-42",
				new ProductPriceController.PriceChange(new BigDecimal("450.00"))).get(15, TimeUnit.SECONDS);

		assertEquals(KafkaPlaygroundConfig.PRICE_TOPIC, first.topic());
		assertEquals("product-42", first.productId());
		assertEquals("500.00", first.price());
		assertEquals(first.partition(), second.partition());
		assertEquals(first.offset() + 1, second.offset());

		verify(consumer, timeout(15000)).consume(argThat(record -> matches(record, first)));
		verify(consumer, timeout(15000)).consume(argThat(record -> matches(record, second)));
		var ordered = inOrder(consumer);
		ordered.verify(consumer).consume(argThat(record -> matches(record, first)));
		ordered.verify(consumer).consume(argThat(record -> matches(record, second)));
	}

	@Test
	void httpEndpointReturnsBrokerMetadataAndAcceptsZero() throws Exception {
		var pending = mvc.perform(post("/kafka/products/free-product/price")
						.contentType("application/json").content("{\"price\":0}"))
				.andExpect(request().asyncStarted()).andReturn();
		pending.getAsyncResult(15000);

		mvc.perform(asyncDispatch(pending))
				.andExpect(status().isOk())
				.andExpect(jsonPath("$.topic").value(KafkaPlaygroundConfig.PRICE_TOPIC))
				.andExpect(jsonPath("$.productId").value("free-product"))
				.andExpect(jsonPath("$.price").value("0"))
				.andExpect(jsonPath("$.partition").isNumber())
				.andExpect(jsonPath("$.offset").isNumber());
	}

	@Test
	void httpEndpointRejectsInvalidPrices() throws Exception {
		for (String body : new String[] {"{}", "{\"price\":-1}", "{\"price\":\"not-a-price\"}"}) {
			mvc.perform(post("/kafka/products/product-42/price")
							.contentType("application/json").content(body))
					.andExpect(status().isBadRequest());
		}
	}

	@Test
	void rejectsMissingOrNegativePricesAndBlankProductIds() {
		assertEquals(400, assertThrows(ResponseStatusException.class,
				() -> controller.changePrice("product-42", new ProductPriceController.PriceChange(null)))
				.getStatusCode().value());
		assertThrows(ResponseStatusException.class, () -> controller.changePrice("product-42",
				new ProductPriceController.PriceChange(new BigDecimal("-1"))));
		assertThrows(ResponseStatusException.class, () -> controller.changePrice(" ",
				new ProductPriceController.PriceChange(BigDecimal.ZERO)));
	}

	private boolean matches(ConsumerRecord<String, String> record,
			ProductPriceController.PublishedPrice published) {
		return record != null && record.topic().equals(published.topic())
				&& record.key().equals(published.productId()) && record.value().equals(published.price())
				&& record.partition() == published.partition() && record.offset() == published.offset();
	}
}
