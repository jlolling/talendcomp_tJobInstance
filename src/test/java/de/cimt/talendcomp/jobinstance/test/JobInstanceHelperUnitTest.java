package de.cimt.talendcomp.jobinstance.test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.lang.reflect.Field;
import java.math.BigDecimal;
import java.text.SimpleDateFormat;
import java.util.Arrays;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.Map;

import org.junit.Test;

import de.cimt.talendcomp.jobinstance.manage.JobExit;
import de.cimt.talendcomp.jobinstance.manage.JobInfo;
import de.cimt.talendcomp.jobinstance.manage.JobInstanceCounterHelper;
import de.cimt.talendcomp.jobinstance.manage.JobInstanceHelper;

/**
 * Tests of JobInstanceHelper and JobInfo which do not need a database.
 */
public class JobInstanceHelperUnitTest {

	@Test
	public void testCleanupContext() {
		assertEquals("test_2", JobInstanceHelper.getCleanedContext("test_2_98765"));
		assertEquals("test_2_123", JobInstanceHelper.getCleanedContext(" test_2_123 "));
		assertEquals("Default", JobInstanceHelper.getCleanedContext("Default"));
	}

	@Test
	public void testEnforceTextLength() {
		assertNull(JobInstanceHelper.enforceTextLength(null, 10, 0));
		assertNull(JobInstanceHelper.enforceTextLength("   ", 10, 0));
		assertEquals("short", JobInstanceHelper.enforceTextLength(" short ", 10, 0));
		String text = "0123456789ABCDEFGHIJ";
		assertEquals("cut at end", "0123456...", JobInstanceHelper.enforceTextLength(text, 10, 0));
		assertEquals("cut in the middle", "012...HIJ", JobInstanceHelper.enforceTextLength(text, 10, 1));
		assertEquals("cut at start", "...DEFGHIJ", JobInstanceHelper.enforceTextLength(text, 10, 2));
	}

	// ---------------------------------------------------------------- retrieveJobReturn (tJobInstanceEnd)

	@Test
	public void testRetrieveJobReturnWithoutErrors() {
		Map<String, Object> globalMap = new LinkedHashMap<>();
		JobExit exit = JobInstanceHelper.retrieveJobReturn(globalMap, 0);
		assertEquals(Integer.valueOf(0), exit.getCode());
		assertNull(exit.getMessage());
	}

	@Test
	public void testRetrieveJobReturnUsesTDieCodeAndMessage() {
		Map<String, Object> globalMap = new LinkedHashMap<>();
		globalMap.put("tDie_1_DIE_CODE", 0);
		globalMap.put("tDie_2_DIE_CODE", 5);
		globalMap.put("tDie_2_DIE_MESSAGE", "no data");
		JobExit exit = JobInstanceHelper.retrieveJobReturn(globalMap, 1);
		assertEquals(Integer.valueOf(5), exit.getCode());
		assertEquals("tDie_2:no data", exit.getMessage());
	}

	@Test
	public void testRetrieveJobReturnIgnoresDefaultTDieMessage() {
		Map<String, Object> globalMap = new LinkedHashMap<>();
		globalMap.put("tDie_1_DIE_CODE", 4);
		globalMap.put("tDie_1_DIE_MESSAGE", "the end is near");
		JobExit exit = JobInstanceHelper.retrieveJobReturn(globalMap, 1);
		assertEquals(Integer.valueOf(4), exit.getCode());
		assertNull(exit.getMessage());
	}

	@Test
	public void testRetrieveJobReturnCollectsErrorMessages() {
		Map<String, Object> globalMap = new LinkedHashMap<>();
		globalMap.put("tDBInput_1_ERROR_MESSAGE", "table not found");
		globalMap.put("tRunJob_1_ERROR_MESSAGE", "child failed");
		globalMap.put("tRunJob_1_CHILD_RETURN_CODE", 3);
		globalMap.put("tRunJob_1_CHILD_EXCEPTION_STACKTRACE", "stack");
		globalMap.put("tLogRow_1_ERROR_MESSAGE", null);
		JobExit exit = JobInstanceHelper.retrieveJobReturn(globalMap, 1);
		assertEquals(Integer.valueOf(1), exit.getCode());
		String m = exit.getMessage();
		assertTrue(m, m.contains("tDBInput_1:table not found"));
		assertTrue(m, m.contains("tRunJob_1:child failed"));
		assertTrue(m, m.contains("tRunJob_1 returncode: 3"));
		assertTrue(m, m.contains("tRunJob_1 stacktrace: stack"));
		assertFalse(m, m.contains("tLogRow_1"));
	}

	@Test
	public void testRetrieveJobReturnOverrideDieCode() {
		Map<String, Object> globalMap = new LinkedHashMap<>();
		globalMap.put(JobInstanceHelper.OVERRIDE_DIE_CODE_KEY, 42);
		globalMap.put("tDie_1_DIE_CODE", 5);
		globalMap.put("tDBInput_1_ERROR_MESSAGE", "ignored");
		JobExit exit = JobInstanceHelper.retrieveJobReturn(globalMap, 1);
		assertEquals(Integer.valueOf(42), exit.getCode());
		assertNull(exit.getMessage());
	}

	// ---------------------------------------------------------------- work item

	@Test
	public void testSetJobWorkItemTypes() throws Exception {
		JobInstanceHelper h = new JobInstanceHelper();
		h.setJobWorkItem("", true);
		assertNull("empty string as null", h.getJobWorkItem());
		h.setJobWorkItem("", false);
		assertEquals("", h.getJobWorkItem());
		h.setJobWorkItem(Long.valueOf(12L), true);
		assertEquals("12", h.getJobWorkItem());
		h.setJobWorkItem(new BigDecimal("1.50"), true);
		assertEquals("1.50", h.getJobWorkItem());
		h.setJobWorkItem(new byte[] {0x0A, (byte) 0xFF}, true);
		assertEquals("x'0AFF'", h.getJobWorkItem());
		Date d = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").parse("2026-12-07 10:11:12");
		h.setJobWorkItem((Object) d, true);
		assertEquals("2026-12-07 10:11:12", h.getJobWorkItem());
	}

	@Test
	public void testCurrentProcessInfo() {
		JobInstanceHelper h = new JobInstanceHelper();
		assertEquals(MonitorDb.currentPid(), h.getOSPid());
		assertEquals(MonitorDb.currentHostName(), h.getHostName());
	}

	// ---------------------------------------------------------------- counters and ranges (JobInfo)

	@Test
	public void testCounterTotals() {
		JobInstanceHelper h = new JobInstanceHelper();
		h.addCountInput(10, "a");
		h.addCountInput(5, null);
		h.subCountInput(3, "a");
		h.addCountInput(null, "a");
		h.addCountOutput(8, null);
		h.subCountOutput(2, null);
		h.addCountReject(4, null);
		h.subCountReject(1, null);
		h.addCountDelete(6, null);
		h.subCountDelete(2, null);
		assertEquals(12, h.getCountInput());
		assertEquals(6, h.getCountOutput());
		assertEquals(3, h.getCountRejected());
		assertEquals(4, h.getCountDeleted());
	}

	@Test
	public void testTimeRange() {
		JobInfo ji = new JobInfo();
		Date d1 = new Date(1000);
		Date d2 = new Date(3000);
		Date d3 = new Date(2000);
		ji.checkTimeRange(d1);
		ji.checkTimeRange(d2);
		ji.checkTimeRange(d3);
		ji.checkTimeRange((Date) null);
		assertEquals(d1, ji.getTimeRangeStart());
		assertEquals(d2, ji.getTimeRangeEnd());
	}

	@Test
	public void testValueRangeNumeric() {
		JobInfo ji = new JobInfo();
		ji.checkValueRange(Long.valueOf(9));
		ji.checkValueRange(Long.valueOf(100));
		ji.checkValueRange(Long.valueOf(10));
		assertEquals("numeric, not lexical comparison", "9", ji.getValueRangeStart());
		assertEquals("100", ji.getValueRangeEnd());

		JobInfo bd = new JobInfo();
		bd.checkValueRange(new BigDecimal("2.5"));
		bd.checkValueRange(new BigDecimal("-1"));
		assertEquals("-1", bd.getValueRangeStart());
		assertEquals("2.5", bd.getValueRangeEnd());
	}

	@Test
	public void testValueRangeString() {
		JobInfo ji = new JobInfo();
		ji.checkValueRange("m");
		ji.checkValueRange("b");
		ji.checkValueRange("x");
		ji.checkValueRange("  ");
		assertEquals("b", ji.getValueRangeStart());
		assertEquals("x", ji.getValueRangeEnd());
	}

	@Test
	public void testIsRootJob() {
		JobInfo ji = new JobInfo();
		ji.setGuid("g1");
		assertTrue("no root guid", ji.isRootJob());
		ji.setRootJobGuid("g1");
		assertTrue(ji.isRootJob());
		ji.setRootJobGuid("g0");
		assertFalse(ji.isRootJob());
	}

	@Test
	public void testResetCounterResetsAllCounters() {
		JobInfo ji = new JobInfo();
		ji.addCountInput(1);
		ji.addCountOutput(2);
		ji.addCountReject(3);
		ji.addCountUpdate(4);
		ji.addCountDelete(5);
		ji.resetCounter();
		assertEquals(Arrays.asList(0, 0, 0, 0, 0), Arrays.asList(ji.getCountInput(), ji.getCountOutput(),
				ji.getCountReject(), ji.getCountUpdate(), ji.getCountDelete()));
	}

	@Test
	public void testMemoryMonitorKeepsRunning() throws Exception {
		JobInstanceHelper.startMemoryMonitoring();
		try {
			Thread.sleep(1500);
			Field f = JobInstanceHelper.class.getDeclaredField("memoryMonitor");
			f.setAccessible(true);
			Thread monitor = (Thread) f.get(null);
			assertTrue("memory monitor thread must still run", monitor != null && monitor.isAlive());
			assertTrue("must not prevent the JVM from exiting", monitor.isDaemon());
			assertTrue(JobInstanceHelper.getMaxUsedMemory() > 0);
			JobInstanceHelper.stopMemoryMonitoring();
			monitor.join(2000);
			assertFalse("stopped", monitor.isAlive());
		} finally {
			JobInstanceHelper.stopMemoryMonitoring();
		}
	}

	@Test(expected = IllegalArgumentException.class)
	public void testHostIndexOutOfRange() {
		new JobInstanceHelper().setHostIndex(256);
	}

	@Test
	public void testScannerCounters() {
		JobInstanceHelper h = new JobInstanceHelper();
		h.incrementNbLine("scan_1");
		h.incrementNbLine("scan_1");
		h.incrementFlowCount("scan_1");
		assertEquals(2, h.getNbLine("scan_1"));
		assertEquals(2, h.getNbLineTotal("scan_1"));
		assertEquals(1, h.getFlowCount("scan_1"));
		h.resetNbLine("scan_1");
		h.incrementNbLine("scan_1");
		assertEquals(1, h.getNbLine("scan_1"));
		assertEquals(3, h.getNbLineTotal("scan_1"));
		assertEquals(0, h.getNbLine("scan_2"));
	}

	@Test
	public void testCountersAreSeparated() {
		JobInstanceHelper h = new JobInstanceHelper();
		h.addCountInput(10, null);
		h.addCountOutput(20, null);
		h.addCountUpdate(5, null);
		h.addCountUpdate(3, null);
		h.subCountUpdate(1, null);
		h.addCountReject(2, null);
		h.addCountDelete(4, null);
		assertEquals(10, h.getCountInput());
		assertEquals(20, h.getCountOutput());
		assertEquals(7, h.getCountUpdate());
		assertEquals(2, h.getCountRejected());
		assertEquals(4, h.getCountDeleted());
	}

	@Test
	public void testCountersAsText() {
		JobInstanceHelper h = new JobInstanceHelper();
		h.setJobName("junit_print_counters");
		h.addCountInput(60, "customers");
		h.addCountInput(40, "orders");
		h.addCountOutput(90, null);
		h.addCountReject(10, "orders");
		h.subCountInput(5, "orders");
		String text = h.getCountersAsText();
		String expected = "Counters of job instance 0 (job: junit_print_counters):\n"
				+ "  input: 95\n"
				+ "  output: 90\n"
				+ "  update: 0\n"
				+ "  reject: 10\n"
				+ "  delete: 0\n"
				+ "  input [customers]: 60\n"
				+ "  input [orders]: 35\n"
				+ "  reject [orders]: 10";
		assertEquals(expected, text);
	}

	@Test
	public void testPrintOnlyCountersAreNotWritten() throws Exception {
		JobInstanceCounterHelper ch = new JobInstanceCounterHelper();
		ch.addToCounter("customers", 60, "input");
		ch.setSaveCounters(false);
		// no connection: any attempt to write would fail
		ch.writeCounters();
		assertEquals(1, ch.getCounterLines().size());
		assertEquals("input [customers]: 60", ch.getCounterLines().get(0));
	}

}
