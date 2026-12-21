package learn.tech_labs;

import learn.tech_labs.exampleproject.nested.ExampleComponent;
import learn.tech_labs.raft.RaftDemoCluster;
import learn.tech_labs.raft.controller.RaftDemoController;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.web.servlet.mvc.method.annotation.RequestMappingHandlerMapping;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest(properties = {"projects.raft.enabled=false", "projects.kafka.enabled=false"})
class ProjectSwitchTests {

	@Autowired
	private ApplicationContext context;

	@Autowired
	private RequestMappingHandlerMapping mappings;

	@Test
	void disablingRaftDoesNotDisableOtherProjects() {
		assertTrue(context.getBeansOfType(RaftDemoCluster.class).isEmpty());
		assertTrue(context.getBeansOfType(RaftDemoController.class).isEmpty());
		assertFalse(mappings.getHandlerMethods().values().stream()
				.anyMatch(method -> method.getBeanType().equals(RaftDemoController.class)));
		assertFalse(mappings.getHandlerMethods().keySet().stream()
				.anyMatch(mapping -> mapping.getPatternValues().contains("/raft/status")));
		assertEquals(1, context.getBeansOfType(ExampleComponent.class).size());
	}
}
