package learn.tech_labs.kafka.outbox;

import java.math.BigDecimal;

import jakarta.persistence.EntityManager;
import jakarta.persistence.LockModeType;
import learn.tech_labs.kafka.database.Product;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

@Service
@Profile("kafka-a")
public class OutboxPriceService {

	private final EntityManager entities;

	public OutboxPriceService(EntityManager entities) {
		this.entities = entities;
	}

	@Transactional
	public QueuedPrice changePrice(long id, BigDecimal price) {
		if (price == null || price.signum() < 0 || price.scale() > 2
				|| price.compareTo(new BigDecimal("9999999999.99")) > 0) {
			throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
					"Price must be between 0 and 9999999999.99, with at most two decimal places");
		}
		Product product = entities.find(Product.class, id, LockModeType.PESSIMISTIC_WRITE);
		if (product == null) {
			throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Product not found: " + id);
		}
		product.setPrice(price);
		PriceOutbox event = new PriceOutbox(id, price);
		entities.persist(event);
		return new QueuedPrice(event.getId(), id, price);
	}

	public record QueuedPrice(Long eventId, long productId, BigDecimal price) {}
}
