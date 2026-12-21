package learn.tech_labs.kafka.outbox;

import java.math.BigDecimal;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "price_outbox", schema = "public")
public class PriceOutbox {

	@Id
	@GeneratedValue(strategy = GenerationType.IDENTITY)
	private Long id;

	@Column(nullable = false)
	private Long productId;

	@Column(nullable = false, precision = 12, scale = 2)
	private BigDecimal price;

	@Column(nullable = false)
	private boolean published;

	protected PriceOutbox() {}

	public PriceOutbox(Long productId, BigDecimal price) {
		this.productId = productId;
		this.price = price;
	}

	public Long getId() { return id; }

	public Long getProductId() { return productId; }

	public BigDecimal getPrice() { return price; }

	public void markPublished() { published = true; }
}
