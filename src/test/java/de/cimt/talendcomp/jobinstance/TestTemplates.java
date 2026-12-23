package de.cimt.talendcomp.jobinstance;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.nio.file.Paths;

import javax.xml.parsers.DocumentBuilderFactory;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.BeforeClass;
import org.junit.Test;

import de.jlo.talendcomp.javajet.JetComponent;
import de.jlo.talendcomp.javajet.JetTemplateException;
import de.jlo.talendcomp.javajet.mock.FakeNode;

import org.w3c.dom.Element;
import org.w3c.dom.NodeList;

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

	private String generateLiveCheckBegin(boolean useDataSource, boolean closeConnection) throws Exception {
		JetComponent component = components.get("tJobInstanceLiveCheck");
		FakeNode node = component.createNode("tJobInstanceLiveCheck_1");
		node.setParam("USE_DATA_SOURCE", useDataSource);
		node.setParam("CONNECTION", "tPostgresqlConnection_1");
		node.setParam("CLOSE_CONNECTION", closeConnection);
		return component.generate(JetComponent.BEGIN, node);
	}

	@Test
	public void testLiveCheckCloseConnection() throws Exception {
		assertTrue(generateLiveCheckBegin(false, true).contains("tJobInstanceLiveCheck_1.closeConnection();"));
		assertFalse(generateLiveCheckBegin(false, false).contains("tJobInstanceLiveCheck_1.closeConnection();"));
		// a connection from a data source is always closed (returned to the pool)
		assertTrue(generateLiveCheckBegin(true, false).contains("tJobInstanceLiveCheck_1.closeConnection();"));
	}

	@Test
	public void testLiveCheckCloseConnectionVisibleWithConnectionComponent() throws Exception {
		// CLOSE_CONNECTION only has an effect without data source, so it must be visible exactly then
		Element root = DocumentBuilderFactory.newInstance().newDocumentBuilder()
				.parse(Paths.get("src/main/components/tJobInstanceLiveCheck/tJobInstanceLiveCheck_java.xml").toFile())
				.getDocumentElement();
		NodeList params = root.getElementsByTagName("PARAMETER");
		String showIf = null;
		for (int i = 0; i < params.getLength(); i++) {
			Element p = (Element) params.item(i);
			if ("CLOSE_CONNECTION".equals(p.getAttribute("NAME"))) {
				showIf = p.getAttribute("SHOW_IF");
			}
		}
		assertEquals("(USE_DATA_SOURCE == 'false')", showIf);
	}

}
