package de.cimt.talendcomp.jobinstance.test;

import static de.cimt.talendcomp.jobinstance.test.MonitorDb.minutesAgo;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.sql.Connection;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import de.cimt.talendcomp.jobinstance.manage.JobInfo;
import de.cimt.talendcomp.jobinstance.manage.JobInstanceHelper;

/**
 * Integration tests for tJobInstanceLiveCheck (JobInstanceHelper.cleanupBrokenJobInstances).
 * The running processes are read with the real "ps" command, a dead process is simulated with
 * a PID that cannot exist.
 */
public class JobInstanceLiveCheckTest {

	/** larger than any real PID on Linux, macOS and Windows */
	static final int DEAD_PID = 2_000_000_000;
	private Connection admin;
	private Connection checkConnection;
	private final List<String> jobNames = new ArrayList<>();

	@Before
	public void setUp() {
		admin = MonitorDb.connect();
		checkConnection = MonitorDb.connect();
	}

	@After
	public void tearDown() throws Exception {
		if (checkConnection != null) {
			checkConnection.close();
		}
		if (admin != null) {
			MonitorDb.deleteJobs(admin, jobNames);
			admin.close();
		}
	}

	private String jobName(String testName) {
		String name = MonitorDb.uniqueJobName(testName);
		jobNames.add(name);
		return name;
	}

	/** configured like the generated code of tJobInstanceLiveCheck */
	private JobInstanceHelper newLiveCheck() throws Exception {
		JobInstanceHelper check = new JobInstanceHelper();
		check.setConnection(checkConnection);
		check.setSchemaName(MonitorDb.SCHEMA);
		return check;
	}

	private static boolean containsId(List<JobInfo> list, long id) {
		for (JobInfo ji : list) {
			if (ji.getJobInstanceId() == id) {
				return true;
			}
		}
		return false;
	}

	@Test
	public void testDeadProcessIsMarkedAsDied() throws Exception {
		String jobName = jobName("live_dead");
		String host = MonitorDb.currentHostName();
		long dead = MonitorDb.insertStatus(admin, jobName, null, host, DEAD_PID, minutesAgo(10), null, null, 0);
		long alive = MonitorDb.insertStatus(admin, jobName, null, host, MonitorDb.currentPid(), minutesAgo(10), null, null, 0);
		long finished = MonitorDb.insertStatus(admin, jobName, null, host, DEAD_PID, minutesAgo(20), minutesAgo(15), 0, 7);

		JobInstanceHelper check = newLiveCheck();
		List<JobInfo> died = check.cleanupBrokenJobInstances();

		assertTrue("dead instance must be reported", containsId(died, dead));
		assertFalse("alive instance must not be reported", containsId(died, alive));
		assertFalse("finished instance must not be reported", containsId(died, finished));
		assertTrue(check.getCountProcesses() > 0);
		assertTrue(check.getCountRunningJobInstances() >= 2);
		assertEquals(died.size(), check.getCountBrokenInstances());

		Map<String, Object> deadRow = MonitorDb.readStatus(admin, dead);
		assertNotNull(deadRow.get("job_ended_at"));
		assertEquals(999, deadRow.get("return_code"));
		assertEquals("Process died", deadRow.get("return_message"));
		assertEquals(0, deadRow.get("count_output"));

		assertNull("alive instance stays open", MonitorDb.readStatus(admin, alive).get("job_ended_at"));
		Map<String, Object> finishedRow = MonitorDb.readStatus(admin, finished);
		assertEquals("finished instance unchanged", 0, finishedRow.get("return_code"));
		assertEquals(7, finishedRow.get("count_output"));
	}

	@Test
	public void testOtherHostsAreNotChecked() throws Exception {
		String jobName = jobName("live_other_host");
		long otherHost = MonitorDb.insertStatus(admin, jobName, null, "junit-other-host", DEAD_PID, minutesAgo(10), null, null, 0);
		List<JobInfo> died = newLiveCheck().cleanupBrokenJobInstances();
		assertFalse(containsId(died, otherHost));
		assertNull(MonitorDb.readStatus(admin, otherHost).get("job_ended_at"));
	}

	@Test
	public void testOwnReturnCodeForDeadInstances() throws Exception {
		String jobName = jobName("live_rc");
		long dead = MonitorDb.insertStatus(admin, jobName, null, MonitorDb.currentHostName(), DEAD_PID, minutesAgo(10), null, null, 0);
		JobInstanceHelper check = newLiveCheck();
		check.setReturnCodeForDeadInstances(77);
		check.cleanupBrokenJobInstances();
		assertEquals(77, MonitorDb.readStatus(admin, dead).get("return_code"));
	}

	@Test
	public void testDelaySkipsRecentlyStartedInstances() throws Exception {
		String jobName = jobName("live_delay");
		String host = MonitorDb.currentHostName();
		long young = MonitorDb.insertStatus(admin, jobName, null, host, DEAD_PID, new Timestamp(System.currentTimeMillis() - 5_000L), null, null, 0);
		long old = MonitorDb.insertStatus(admin, jobName, null, host, DEAD_PID, minutesAgo(10), null, null, 0);
		JobInstanceHelper check = newLiveCheck();
		check.setDelayForCheckInstancesInSec(60);
		List<JobInfo> died = check.cleanupBrokenJobInstances();
		assertFalse("started within the delay", containsId(died, young));
		assertTrue(containsId(died, old));
		assertNull(MonitorDb.readStatus(admin, young).get("job_ended_at"));
	}

	@Test
	public void testInstancesStartedBeforeLastSystemStartAreClosed() throws Exception {
		String jobName = jobName("live_reboot");
		String host = MonitorDb.currentHostName();
		// the PID exists, but the entry is older than the last system start: the PID has been reused
		long beforeReboot = MonitorDb.insertStatus(admin, jobName, null, host, MonitorDb.currentPid(), minutesAgo(60), null, null, 0);
		long afterReboot = MonitorDb.insertStatus(admin, jobName, null, host, MonitorDb.currentPid(), minutesAgo(10), null, null, 0);
		JobInstanceHelper check = newLiveCheck();
		check.setLastSystemStart(new Date(System.currentTimeMillis() - 30 * 60_000L));
		check.cleanupBrokenJobInstances();
		Map<String, Object> row = MonitorDb.readStatus(admin, beforeReboot);
		assertNotNull(row.get("job_ended_at"));
		assertEquals(999, row.get("return_code"));
		assertNull(MonitorDb.readStatus(admin, afterReboot).get("job_ended_at"));
	}

	@Test
	public void testLastSystemStartOnlyAffectsOwnHost() throws Exception {
		String jobName = jobName("live_reboot_other_host");
		long otherHost = MonitorDb.insertStatus(admin, jobName, null, "junit-other-host", DEAD_PID, minutesAgo(60), null, null, 0);
		JobInstanceHelper check = newLiveCheck();
		check.setLastSystemStart(new Date(System.currentTimeMillis() - 30 * 60_000L));
		check.cleanupBrokenJobInstances();
		assertNull("instance of another host must stay open", MonitorDb.readStatus(admin, otherHost).get("job_ended_at"));
	}

	@Test(expected = IllegalArgumentException.class)
	public void testLastSystemStartInTheFutureIsRejected() throws Exception {
		newLiveCheck().setLastSystemStart(new Date(System.currentTimeMillis() + 60_000L));
	}

}
