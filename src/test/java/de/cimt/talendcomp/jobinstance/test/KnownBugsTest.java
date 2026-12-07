package de.cimt.talendcomp.jobinstance.test;

import static de.cimt.talendcomp.jobinstance.test.MonitorDb.minutesAgo;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.lang.reflect.Field;
import java.sql.Connection;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.List;

import org.junit.After;
import org.junit.Test;

import de.cimt.talendcomp.jobinstance.manage.JID;
import de.cimt.talendcomp.jobinstance.manage.JobInfo;
import de.cimt.talendcomp.jobinstance.manage.JobInstanceHelper;

/**
 * Each test describes the expected behaviour of a known bug and therefore fails as long as the bug exists.
 *
 * This class is excluded from the normal build (see maven-surefire-plugin in pom.xml).
 * Run it explicitly with: mvn test -Dtest=KnownBugsTest
 *
 * When a bug is fixed, move its test into the regular test class.
 */
public class KnownBugsTest {

	private static final long JID_TIME_OFFSET = 946681200000L; // JID.TIME_OFFSET
	private final List<String> jobNames = new ArrayList<>();
	private final List<Connection> connections = new ArrayList<>();
	private Connection admin;

	@After
	public void tearDown() throws Exception {
		for (Connection c : connections) {
			if (c.isClosed() == false) {
				c.close();
			}
		}
		if (jobNames.isEmpty() == false) {
			MonitorDb.deleteJobs(admin(), jobNames);
		}
		if (admin != null) {
			admin.close();
		}
	}

	private Connection admin() {
		if (admin == null) {
			admin = MonitorDb.connect();
		}
		return admin;
	}

	private JobInstanceHelper newHelper(String testName) throws Exception {
		String jobName = MonitorDb.uniqueJobName(testName);
		jobNames.add(jobName);
		Connection c = MonitorDb.connect();
		connections.add(c);
		return MonitorDb.newHelper(c, jobName);
	}

	/**
	 * JobInstanceHelper.subCountDelete calls ch.addToCounter instead of ch.subToCounter:
	 * the named delete counter in JOB_INSTANCE_COUNTERS is increased instead of decreased.
	 */
	@Test
	public void testSubCountDeleteDecreasesNamedCounter() throws Exception {
		JobInstanceHelper helper = newHelper("bug_sub_delete");
		long id = helper.createEntry();
		helper.addCountDelete(10, "deleted");
		helper.subCountDelete(3, "deleted");
		helper.updateEntry();
		assertEquals("total in JOB_INSTANCE_STATUS", 7, MonitorDb.readStatus(admin(), id).get("count_deleted"));
		assertEquals(Collections.singletonList("delete:deleted=7"), MonitorDb.readCounters(admin(), id));
	}

	/**
	 * JobInstanceHelper.cleanupByTimerange only works when a work item is set
	 * (condition copied from cleanupByWorkItem), although the work item is not part of its delete statement.
	 */
	@Test
	public void testCleanupByTimerangeWithoutWorkItem() throws Exception {
		JobInstanceHelper helper = newHelper("bug_cleanup_time");
		long old = MonitorDb.insertStatus(admin(), helper.getJobName(), null, "host", 1, minutesAgo(5 * 60), minutesAgo(4 * 60), 0, 1);
		helper.createEntry();
		helper.setReturnCode(0);
		helper.updateEntry();
		assertEquals(1, helper.cleanupByTimerange(2));
		assertNull("old instance must be deleted", MonitorDb.readStatus(admin(), old));
	}

	/**
	 * getJobInfoFromResultSet does not read PROCESS_INSTANCE_NAME, getPrevProcessInstanceName() is always null.
	 */
	@Test
	public void testPrevProcessInstanceName() throws Exception {
		JobInstanceHelper run1 = newHelper("bug_prev_process_name");
		run1.setProcessInstanceName("process_A");
		run1.createEntry();
		run1.setReturnCode(0);
		run1.updateEntry();
		JobInstanceHelper run2 = MonitorDb.newHelper(run1.getConnection(), run1.getJobName());
		run2.createEntry();
		assertTrue(run2.retrievePreviousInstanceData(true, false, false, false, false));
		assertEquals("process_A", run2.getPrevProcessInstanceName());
	}

	/**
	 * updateEntry writes the named counters on every call: calling it twice doubles the rows
	 * in JOB_INSTANCE_COUNTERS (the status row itself is just updated twice).
	 */
	@Test
	public void testUpdateEntryTwiceDoesNotDuplicateCounters() throws Exception {
		JobInstanceHelper helper = newHelper("bug_counters_twice");
		long id = helper.createEntry();
		helper.addCountInput(5, "source");
		helper.updateEntry();
		helper.updateEntry();
		assertEquals(Collections.singletonList("input:source=5"), MonitorDb.readCounters(admin(), id));
	}

	/**
	 * The update for instances started before the last system start has no HOST_NAME condition:
	 * running instances on other servers are marked as died too.
	 * Questionable whether intended. Note: tJobInstanceLiveCheck does not pass its parameter
	 * LAST_SYSTEM_START to the helper at all, so currently only reachable through the library.
	 */
	@Test
	public void testLastSystemStartOnlyAffectsOwnHost() throws Exception {
		JobInstanceHelper check = newHelper("bug_reboot_other_host");
		long otherHost = MonitorDb.insertStatus(admin(), check.getJobName(), null, "junit-other-host",
				JobInstanceLiveCheckTest.DEAD_PID, minutesAgo(60), null, null, 0);
		check.setLastSystemStart(new Date(System.currentTimeMillis() - 30 * 60_000L));
		check.cleanupBrokenJobInstances();
		assertNull("instance of another host must stay open", MonitorDb.readStatus(admin(), otherHost).get("job_ended_at"));
	}

	/**
	 * JID.getTimePart shifts by 12 bits, createJID puts the time 16 bits to the left
	 * (8 bit host index + 8 bit sequence). The class comment describes yet another layout (51/12 bits).
	 */
	@Test
	public void testJidTimePart() throws Exception {
		JID jid = new JID();
		long id = jid.createJID();
		assertEquals(jid.getCurrentMillisecond() - JID_TIME_OFFSET, jid.getTimePart(id));
	}

	/**
	 * The memory monitor thread has no loop: it measures once and ends,
	 * so the maximum memory usage reported by tJobInstanceEnd is not monitored during the job.
	 */
	@Test
	public void testMemoryMonitorKeepsRunning() throws Exception {
		JobInstanceHelper.startMemoryMonitoring();
		try {
			Thread.sleep(1500);
			Field f = JobInstanceHelper.class.getDeclaredField("memoryMonitor");
			f.setAccessible(true);
			Thread monitor = (Thread) f.get(null);
			assertTrue("memory monitor thread must still run", monitor != null && monitor.isAlive());
		} finally {
			JobInstanceHelper.stopMemoryMonitoring();
		}
	}

	/**
	 * JobInfo.resetCounter resets input, output and reject, but not update and delete.
	 */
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

}
