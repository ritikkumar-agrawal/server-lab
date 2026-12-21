package learn.tech_labs.kafka.database;

import java.math.BigDecimal;
import java.util.List;

import jakarta.persistence.EntityManager;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@Profile({"kafka-a", "kafka-b"})
@RequestMapping("/kafka/db/products")
@Transactional(readOnly = true)
public class ProductController {

	private final EntityManager entities;

	public ProductController(EntityManager entities) {
		this.entities = entities;
	}

	@GetMapping
	public List<ProductView> products() {
		return entities.createQuery("select p from Product p order by p.id", Product.class)
				.getResultList().stream().map(ProductView::from).toList();
	}

	@GetMapping("/{id}")
	public ProductView product(@PathVariable long id) {
		Product product = entities.find(Product.class, id);
		if (product == null) {
			throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Product not found: " + id);
		}
		return ProductView.from(product);
	}

	public record ProductView(Long id, String name, BigDecimal price) {
		public static ProductView from(Product product) {
			return new ProductView(product.getId(), product.getName(), product.getPrice());
		}
	}
}
