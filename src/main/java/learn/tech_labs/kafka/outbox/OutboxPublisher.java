package learn.tech_labs.kafka.outbox;

import java.util.concurrent.TimeUnit;

import jakarta.persistence.EntityManager;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.ObjectMapper;

@Component
@Profile("kafka-a")
public class OutboxPublisher {

	private final EntityManager entities;
	private final KafkaTemplate<String, String> kafka;
	private final ObjectMapper json;

	public OutboxPublisher(EntityManager entities, KafkaTemplate<String, String> kafka, ObjectMapper json) {
		this.entities = entities;
		this.kafka = kafka;
		this.json = json;
	}

	@Scheduled(fixedDelay = 1000)
	@Transactional(rollbackFor = Exception.class)
	public void publishPending() throws Exception {
		// One database-wide lock serializes publishers, including across app instances.
		entities.createNativeQuery("select pg_advisory_xact_lock(714203)").getSingleResult();
		var pending = entities.createQuery(
				"select e from PriceOutbox e where e.published = false order by e.id", PriceOutbox.class)
				.setMaxResults(50).getResultList();
		for (PriceOutbox event : pending) {
			String value = json.writeValueAsString(new OutboxPriceService.QueuedPrice(
					event.getId(), event.getProductId(), event.getPrice()));
			try {
				kafka.send(OutboxConfig.TOPIC, event.getProductId().toString(), value).get(15, TimeUnit.SECONDS);
			}
			catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				throw e;
			}
			// A crash before the DB commit may resend this event; eventId enables deduplication.
			event.markPublished();
		}
	}
}
