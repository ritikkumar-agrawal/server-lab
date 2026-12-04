package learn.lift_design;

import java.io.IOException;

import org.springframework.context.EnvironmentAware;
import org.springframework.core.env.Environment;
import org.springframework.core.type.classreading.MetadataReader;
import org.springframework.core.type.classreading.MetadataReaderFactory;
import org.springframework.core.type.filter.TypeFilter;

public class DisabledProjectFilter implements TypeFilter, EnvironmentAware {

	private static final String BASE_PACKAGE = LiftDesignApplication.class.getPackageName() + ".";

	private Environment environment;

	@Override
	public void setEnvironment(Environment environment) {
		this.environment = environment;
	}

	@Override
	public boolean match(MetadataReader metadataReader, MetadataReaderFactory metadataReaderFactory)
			throws IOException {
		String className = metadataReader.getClassMetadata().getClassName();
		if (!className.startsWith(BASE_PACKAGE)) {
			return false;
		}

		String relativeName = className.substring(BASE_PACKAGE.length());
		int separator = relativeName.indexOf('.');
		if (separator < 0) {
			return false;
		}

		String project = relativeName.substring(0, separator);
		return !environment.getProperty("projects." + project + ".enabled", Boolean.class, true);
	}
}
