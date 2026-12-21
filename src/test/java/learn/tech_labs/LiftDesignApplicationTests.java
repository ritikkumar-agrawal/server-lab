package learn.tech_labs;

import learn.tech_labs.exampleproject.nested.ExampleComponent;
import learn.tech_labs.kafka.basic.KafkaPlaygroundConfig;
import learn.tech_labs.kafka.basic.ProductPriceConsumer;
import learn.tech_labs.kafka.basic.ProductPriceController;
import learn.tech_labs.raft.RaftDemoCluster;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest(properties = {"projects.kafka.enabled=false", "projects.raft.enabled=true"})
class LiftDesignApplicationTests {

	@Autowired
	private ApplicationContext context;

	@Test
	void contextLoads() {
		assertEquals(1, context.getBeansOfType(RaftDemoCluster.class).size());
		assertEquals(1, context.getBeansOfType(ExampleComponent.class).size());
		assertTrue(context.getBeansOfType(KafkaPlaygroundConfig.class).isEmpty());
		assertTrue(context.getBeansOfType(ProductPriceController.class).isEmpty());
		assertTrue(context.getBeansOfType(ProductPriceConsumer.class).isEmpty());
	}

}
