package learn.tech_labs.kafka.embeddedcdc;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import io.debezium.engine.ChangeEvent;
import io.debezium.engine.DebeziumEngine;
import io.debezium.engine.format.Json;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Profile;
import org.springframework.core.env.Environment;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
@Profile("kafka-b")
public class EmbeddedCdcEngine implements SmartLifecycle {

	private static final Logger log = LoggerFactory.getLogger(EmbeddedCdcEngine.class);
	private final Environment environment;
	private final KafkaTemplate<String, String> kafka;
	private DebeziumEngine<ChangeEvent<String, String>> engine;
	private ExecutorService executor;
	private volatile boolean running;

	public EmbeddedCdcEngine(Environment environment, KafkaTemplate<String, String> kafka) {
		this.environment = environment;
		this.kafka = kafka;
	}

	@Override
	public synchronized void start() {
		if (running) {
			return;
		}
		Path offsets = Path.of(environment.getRequiredProperty("embedded-cdc.offset-file")).toAbsolutePath();
		try {
			Files.createDirectories(offsets.getParent());
		}
		catch (IOException e) {
			throw new IllegalStateException("Cannot create CDC checkpoint directory: " + offsets, e);
		}
		Properties config = new Properties();
		config.setProperty("name", "java-shop-cdc");
		config.setProperty("connector.class", "io.debezium.connector.postgresql.PostgresConnector");
		config.setProperty("bootstrap.servers", environment.getRequiredProperty("spring.kafka.bootstrap-servers"));
		config.setProperty("key.converter", "org.apache.kafka.connect.json.JsonConverter");
		config.setProperty("value.converter", "org.apache.kafka.connect.json.JsonConverter");
		config.setProperty("database.hostname", environment.getRequiredProperty("embedded-cdc.hostname"));
		config.setProperty("database.port", environment.getRequiredProperty("embedded-cdc.port"));
		config.setProperty("database.dbname", environment.getRequiredProperty("embedded-cdc.database"));
		config.setProperty("database.user", environment.getRequiredProperty("embedded-cdc.username"));
		config.setProperty("database.password", environment.getRequiredProperty("embedded-cdc.password"));
		config.setProperty("topic.prefix", "java-shop");
		config.setProperty("table.include.list", "public.products");
		config.setProperty("plugin.name", "pgoutput");
		config.setProperty("slot.name", environment.getRequiredProperty("embedded-cdc.slot"));
		config.setProperty("publication.name", "shop_products");
		config.setProperty("publication.autocreate.mode", "disabled");
		config.setProperty("snapshot.mode", "initial");
		config.setProperty("decimal.handling.mode", "string");
		config.setProperty("key.converter.schemas.enable", "false");
		config.setProperty("value.converter.schemas.enable", "false");
		config.setProperty("offset.storage", "org.apache.kafka.connect.storage.FileOffsetBackingStore");
		config.setProperty("offset.storage.file.filename", offsets.toString());
		config.setProperty("offset.flush.interval.ms", "1000");
		config.setProperty("record.processing.order", "ORDERED");
		config.setProperty("record.processing.threads", "1");
		engine = DebeziumEngine.create(Json.class).using(config)
				.notifying((records, committer) -> {
					for (var record : records) {
						try {
							kafka.send(EmbeddedCdcConfig.TOPIC, record.key(), record.value())
									.get(15, TimeUnit.SECONDS);
						}
						catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException e) {
							throw new IllegalStateException("CDC publish failed; source checkpoint not advanced", e);
						}
						committer.markProcessed(record);
					}
					committer.markBatchFinished();
				})
				.using((success, message, error) -> {
					running = false;
					if (!success) {
						log.error("Embedded CDC stopped: {}. Restart the app after resolving the cause.", message, error);
					}
					else {
						log.info("Embedded CDC stopped: {}", message);
					}
				}).build();
		executor = Executors.newSingleThreadExecutor(Thread.ofPlatform().name("embedded-shop-cdc").factory());
		running = true;
		executor.execute(engine);
	}

	@Override
	public synchronized void stop() {
		try {
			if (engine != null) {
				engine.close();
			}
			if (executor != null) {
				executor.shutdown();
				if (!executor.awaitTermination(20, TimeUnit.SECONDS)) {
					executor.shutdownNow();
					log.warn("Embedded CDC shutdown timed out; uncheckpointed records may be replayed");
				}
			}
		}
		catch (IOException e) {
			throw new IllegalStateException("Cannot close embedded CDC engine", e);
		}
		catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw new IllegalStateException("Interrupted while stopping embedded CDC engine", e);
		}
		finally {
			running = false;
		}
	}

	@Override
	public boolean isRunning() { return running; }

	@Override
	public int getPhase() { return Integer.MAX_VALUE - 200; }
}
