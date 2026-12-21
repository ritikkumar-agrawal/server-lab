package learn.tech_labs.kafka.basic;

import java.math.BigDecimal;
import java.util.concurrent.CompletableFuture;

import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/kafka/products")
public class ProductPriceController {

	private final KafkaTemplate<String, String> kafka;

	public ProductPriceController(KafkaTemplate<String, String> kafka) {
		this.kafka = kafka;
	}

	@PostMapping("/{productId}/price")
	public CompletableFuture<PublishedPrice> changePrice(
			@PathVariable String productId, @RequestBody PriceChange change) {
		if (productId.isBlank() || change.price() == null || change.price().signum() < 0) {
			throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
					"A product ID and a non-negative price are required");
		}

		String price = change.price().toPlainString();
		CompletableFuture<PublishedPrice> res =  kafka.send(KafkaPlaygroundConfig.PRICE_TOPIC, productId, price)
				.thenApply(result -> new PublishedPrice(result.getRecordMetadata().topic(),
						result.getRecordMetadata().partition(), result.getRecordMetadata().offset(),
						productId, price));
		return res;
	}

	public record PriceChange(BigDecimal price) {}

	public record PublishedPrice(String topic, int partition, long offset, String productId, String price) {}
}
