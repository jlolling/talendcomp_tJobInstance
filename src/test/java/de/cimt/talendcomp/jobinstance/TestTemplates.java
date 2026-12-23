package de.cimt.talendcomp.jobinstance;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import javax.xml.parsers.DocumentBuilderFactory;

import org.junit.BeforeClass;
import org.junit.Test;
import org.w3c.dom.Element;
import org.w3c.dom.NodeList;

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

	private static String getShowIf(String componentName, String paramName) throws Exception {
		Element root = DocumentBuilderFactory.newInstance().newDocumentBuilder()
				.parse(Paths.get("src/main/components/" + componentName + "/" + componentName + "_java.xml").toFile())
				.getDocumentElement();
		NodeList params = root.getElementsByTagName("PARAMETER");
		for (int i = 0; i < params.getLength(); i++) {
			Element p = (Element) params.item(i);
			if (paramName.equals(p.getAttribute("NAME"))) {
				return p.getAttribute("SHOW_IF");
			}
		}
		throw new IllegalArgumentException("Parameter " + paramName + " not found in " + componentName);
	}

	@Test
	public void testStartSchemaNameUsedWithConnectionComponent() throws Exception {
		JetComponent component = components.get("tJobInstanceStart");
		FakeNode node = component.createNode("tJobInstanceStart_1");
		node.setParam("USE_DATA_SOURCE", false);
		node.setParam("CONNECTION", "tPostgresqlConnection_1");
		node.setParam("SCHEMA_NAME", "\"dwh_manage\"");
		String code = component.generate(JetComponent.BEGIN, node);
		assertTrue(code, code.contains("tJobInstanceStart_1.setSchemaName(\"dwh_manage\");"));
	}

	@Test
	public void testStartSchemaNameAlwaysVisible() throws Exception {
		// the template uses SCHEMA_NAME with and without data source, so it must always be visible
		assertEquals("", getShowIf("tJobInstanceStart", "SCHEMA_NAME"));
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
		assertEquals("(USE_DATA_SOURCE == 'false')", getShowIf("tJobInstanceLiveCheck", "CLOSE_CONNECTION"));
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

	@Test
	public void testEndReturnsUpdateCounter() throws Exception {
		JetComponent component = components.get("tJobInstanceEnd");
		FakeNode node = component.createNode("tJobInstanceEnd_1");
		node.setParam("JOB_START_COMP", "tJobInstanceStart_1");
		Map<String, String> row = new LinkedHashMap<>();
		row.put("UPDATE_COUNTER", "((Integer) globalMap.get(\"tDBOutput_1_NB_LINE_UPDATED\"))");
		row.put("ADD", "true");
		row.put("COUNTER_NAME", "");
		node.addTableRow("UPDATES", row);
		String code = component.generate(JetComponent.BEGIN, node);
		assertTrue(code, code.contains("globalMap.put(\"tJobInstanceEnd_1_UPDATE_COUNTER\", tJobInstanceEnd_1.getCountUpdate());"));
	}

	@Test
	public void testStartMarksPreventedEntry() throws Exception {
		JetComponent component = components.get("tJobInstanceStart");
		FakeNode node = component.createNode("tJobInstanceStart_1");
		node.setParam("SINGLETON_JOB_INSTANCE", true);
		node.setParam("SINGLETON_JOB_INSTANCE_AVOID_JOB_STATUS", true);
		String code = component.generate(JetComponent.BEGIN, node);
		assertTrue(code, code.contains("globalMap.put(\"tJobInstanceStart_1_ENTRY_PREVENTED\", true);"));
	}

	@Test
	public void testEndSkipsPreventedEntry() throws Exception {
		JetComponent component = components.get("tJobInstanceEnd");
		FakeNode node = component.createNode("tJobInstanceEnd_1");
		node.setParam("JOB_START_COMP", "tJobInstanceStart_1");
		String code = component.generate(JetComponent.BEGIN, node);
		int posSkip = code.indexOf("Boolean.TRUE.equals(globalMap.get(\"tJobInstanceStart_1_ENTRY_PREVENTED\"))");
		int posThrow = code.indexOf("The tJobInstanceStart component was not initialized");
		assertTrue(code, posSkip > 0);
		// the error for a failed start component must remain
		assertTrue(code, posThrow > posSkip);
	}

	@Test
	public void testDocumentationUrlPointsToComponentDoc() throws Exception {
		String base = "https://github.com/jlolling/talendcomp_tJobInstance/blob/master/";
		for (String componentName : components.keySet()) {
			Element root = DocumentBuilderFactory.newInstance().newDocumentBuilder()
					.parse(Paths.get("src/main/components/" + componentName + "/" + componentName + "_java.xml").toFile())
					.getDocumentElement();
			NodeList urls = root.getElementsByTagName("URL");
			assertEquals(componentName + ": exactly one DOCUMENTATION/URL expected", 1, urls.getLength());
			String url = urls.item(0).getTextContent().trim();
			String docPath = "doc/" + componentName + ".md";
			assertEquals(componentName, base + docPath, url);
			assertTrue(componentName + ": " + docPath + " does not exist", Files.exists(Paths.get(docPath)));
		}
	}

	private FakeNode createEndNodeWithNamedCounter(JetComponent component) throws Exception {
		FakeNode node = component.createNode("tJobInstanceEnd_1");
		node.setParam("JOB_START_COMP", "tJobInstanceStart_1");
		Map<String, String> row = new LinkedHashMap<>();
		row.put("INPUT_COUNTER", "((Integer) globalMap.get(\"tDBInput_1_NB_LINE\"))");
		row.put("ADD", "true");
		row.put("COUNTER_NAME", "\"customers\"");
		node.addTableRow("INPUTS", row);
		return node;
	}

	@Test
	public void testEndPrintsCounters() throws Exception {
		JetComponent component = components.get("tJobInstanceEnd");
		FakeNode node = createEndNodeWithNamedCounter(component);
		node.setParam("PRINT_COUNTERS", true);
		String code = component.generate(JetComponent.BEGIN, node);
		assertTrue(code, code.contains("System.out.println(\"tJobInstanceEnd_1: \" + tJobInstanceEnd_1.getCountersAsText());"));
		// the names are needed for the output, but the counters must not be written into the table
		assertTrue(code, code.contains("tJobInstanceEnd_1.addCountInput(((Integer) globalMap.get(\"tDBInput_1_NB_LINE\")), \"customers\");"));
		assertTrue(code, code.contains("tJobInstanceEnd_1.setSaveNamedCounters(false);"));
	}

	@Test
	public void testEndPrintsAndSavesCounters() throws Exception {
		JetComponent component = components.get("tJobInstanceEnd");
		FakeNode node = createEndNodeWithNamedCounter(component);
		node.setParam("PRINT_COUNTERS", true);
		node.setParam("SAVE_NAMED_COUNTERS", true);
		String code = component.generate(JetComponent.BEGIN, node);
		assertTrue(code, code.contains("getCountersAsText()"));
		assertFalse(code, code.contains("setSaveNamedCounters"));
	}

	@Test
	public void testEndDoesNotPrintCountersByDefault() throws Exception {
		JetComponent component = components.get("tJobInstanceEnd");
		FakeNode node = createEndNodeWithNamedCounter(component);
		String code = component.generate(JetComponent.BEGIN, node);
		assertFalse(code, code.contains("getCountersAsText()"));
		assertFalse(code, code.contains("setSaveNamedCounters"));
		// without saving and printing the name is not used
		assertTrue(code, code.contains("tJobInstanceEnd_1.addCountInput(((Integer) globalMap.get(\"tDBInput_1_NB_LINE\")), null);"));
	}

}
