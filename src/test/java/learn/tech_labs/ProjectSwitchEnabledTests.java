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
import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest(properties = {"projects.raft.enabled=true", "projects.exampleproject.enabled=false",
		"projects.kafka.enabled=false"})
class ProjectSwitchEnabledTests {

	@Autowired
	private ApplicationContext context;

	@Autowired
	private RequestMappingHandlerMapping mappings;

	@Test
	void enablingRaftAndDisablingAnotherProjectAreIndependent() {
		assertEquals(1, context.getBeansOfType(RaftDemoCluster.class).size());
		assertEquals(1, context.getBeansOfType(RaftDemoController.class).size());
		assertTrue(mappings.getHandlerMethods().values().stream()
				.anyMatch(method -> method.getBeanType().equals(RaftDemoController.class)));
		assertTrue(mappings.getHandlerMethods().keySet().stream()
				.anyMatch(mapping -> mapping.getPatternValues().contains("/raft/status")));
		assertTrue(context.getBeansOfType(ExampleComponent.class).isEmpty());
	}
}
