package de.cimt.talendcomp.jobinstance;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.BeforeClass;
import org.junit.Test;

import de.jlo.talendcomp.javajet.JetComponent;
import de.jlo.talendcomp.javajet.JetTemplateException;
import de.jlo.talendcomp.javajet.mock.FakeNode;

/**
 * Translates and compiles all javajet templates (mock-talend-javajet) and generates
 * every phase with the default settings of the component.
 * Finds errors in the template code that otherwise only show up in Talend Studio,
 * and templates reading parameters the _java.xml does not declare.
 */
public class TestTemplates {

	private static Map<String, JetComponent> components;
	private static int expectedCountComponents = 4;
	
	@BeforeClass
	public static void loadComponents() {
		components = JetComponent.loadAll(Paths.get("src/main/components"));
	}

	@Test
	public void testAllComponentsLoaded() {
		assertEquals(expectedCountComponents, components.size());
	}

	@Test
	public void testGenerateWithDefaults() {
		System.out.println("Generate Translators...");
		List<String> errors = new ArrayList<>();
		for (JetComponent component : components.values()) {
			System.out.println("   " + component.getComponentName());
			for (String phase : component.getPhases()) {
				try {
					component.generate(phase, component.createNode(component.getComponentName() + "_1"));
				} catch (JetTemplateException e) {
					errors.add(component.getComponentName() + " " + phase + ": " + e.getMessage());
				}
			}
		}
		assertTrue(String.join("\n", errors), errors.isEmpty());
	}

	@Test
	public void testStartSetsHostIndexForGeneratedJID() throws Exception {
		JetComponent component = components.get("tJobInstanceStart");
		FakeNode node = component.createNode("tJobInstanceStart_1");
		node.setParam("USE_GENERATED_JID", true);
		node.setParam("HOST_INDEX", "5");
		String code = component.generate(JetComponent.BEGIN, node);
		assertTrue(code, code.contains("tJobInstanceStart_1.setHostIndex(5);"));
	}

	@Test
	public void testStartIgnoresHiddenHostIndex() throws Exception {
		JetComponent component = components.get("tJobInstanceStart");
		FakeNode node = component.createNode("tJobInstanceStart_1");
		node.setParam("USE_GENERATED_JID", false);
		node.setParam("HOST_INDEX", "5");
		String code = component.generate(JetComponent.BEGIN, node);
		assertFalse(code, code.contains("setHostIndex"));
	}

}
