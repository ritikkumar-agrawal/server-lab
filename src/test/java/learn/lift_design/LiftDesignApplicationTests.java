package learn.lift_design;

import learn.lift_design.exampleproject.nested.ExampleComponent;
import learn.lift_design.raft.RaftDemoCluster;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;

import static org.junit.jupiter.api.Assertions.assertEquals;

@SpringBootTest
class LiftDesignApplicationTests {

	@Autowired
	private ApplicationContext context;

	@Test
	void contextLoads() {
		assertEquals(1, context.getBeansOfType(RaftDemoCluster.class).size());
		assertEquals(1, context.getBeansOfType(ExampleComponent.class).size());
	}

}
