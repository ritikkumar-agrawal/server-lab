package learn.tech_labs.kafka.outbox;

import java.math.BigDecimal;

import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@Profile("kafka-a")
@RequestMapping("/kafka/a/products")
public class OutboxPriceController {

	private final OutboxPriceService service;

	public OutboxPriceController(OutboxPriceService service) {
		this.service = service;
	}

	@PostMapping("/{id}/price")
	@ResponseStatus(HttpStatus.ACCEPTED)
	public OutboxPriceService.QueuedPrice changePrice(@PathVariable long id, @RequestBody PriceChange change) {
		return service.changePrice(id, change.price());
	}

	public record PriceChange(BigDecimal price) {}
}
