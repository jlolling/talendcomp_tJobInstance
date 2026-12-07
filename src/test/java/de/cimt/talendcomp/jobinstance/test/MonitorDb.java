package de.cimt.talendcomp.jobinstance.test;

import static org.junit.Assume.assumeNoException;

import java.lang.management.ManagementFactory;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import de.cimt.talendcomp.jobinstance.manage.JobInstanceHelper;

/**
 * Access to the PostgreSQL test database "monitor" (schema dwh_manage, created with
 * src/main/resources/create_table_pgsql.sql).
 *
 * Connection settings come from the system properties or environment variables
 * monitor.url / MONITOR_URL, monitor.user / MONITOR_USER, monitor.password / MONITOR_PASSWORD.
 * Default: jdbc:postgresql://localhost:5433/monitor with postgres/postgres, the container
 * talendcomp_tJobInstance of docker/docker-compose.yml (start: docker compose -f docker/docker-compose.yml up -d --wait).
 *
 * If the database cannot be reached, the tests are skipped (JUnit assumption) instead of failing.
 */
public class MonitorDb {

	public static final String SCHEMA = "dwh_manage";
	public static final String SEQUENCE_EXPRESSION = "nextval('" + SCHEMA + ".seq_job_instance_id')";
	public static final String JOB_NAME_PREFIX = "junit_";

	private static String setting(String property, String env, String defaultValue) {
		String value = System.getProperty(property);
		if (value == null || value.trim().isEmpty()) {
			value = System.getenv(env);
		}
		return (value == null || value.trim().isEmpty()) ? defaultValue : value.trim();
	}

	public static String url() {
		return setting("monitor.url", "MONITOR_URL", "jdbc:postgresql://localhost:5433/monitor");
	}

	/**
	 * Opens a new connection or skips the calling test if the database is not available.
	 */
	public static Connection connect() {
		try {
			Class.forName("org.postgresql.Driver");
			return DriverManager.getConnection(
					url(),
					setting("monitor.user", "MONITOR_USER", "postgres"),
					setting("monitor.password", "MONITOR_PASSWORD", "postgres"));
		} catch (Exception e) {
			assumeNoException("Test database " + url() + " not available", e);
			return null; // never reached
		}
	}

	/**
	 * @return a job name unique for this test run, recognisable as test data
	 */
	public static String uniqueJobName(String testName) {
		return JOB_NAME_PREFIX + testName + "_" + UUID.randomUUID().toString().substring(0, 8);
	}

	public static int currentPid() {
		String name = ManagementFactory.getRuntimeMXBean().getName();
		return Integer.parseInt(name.substring(0, name.indexOf('@')));
	}

	public static String currentHostName() {
		String name = ManagementFactory.getRuntimeMXBean().getName();
		return name.substring(name.indexOf('@') + 1);
	}

	/**
	 * Creates a helper configured like tJobInstanceStart does it for PostgreSQL (sequence for the id).
	 */
	public static JobInstanceHelper newHelper(Connection conn, String jobName) throws Exception {
		JobInstanceHelper helper = new JobInstanceHelper();
		helper.setConnection(conn);
		helper.setSchemaName(SCHEMA);
		helper.setAutoIncrementColumn(false);
		helper.setSequenceExpression(SEQUENCE_EXPRESSION);
		helper.setJobName(jobName);
		helper.setJobGuid(UUID.randomUUID().toString());
		helper.setJobStartedAt(System.currentTimeMillis());
		return helper;
	}

	/**
	 * Inserts a status row directly, used to set up a history or rows of other hosts/processes.
	 * @param endedAt null for a running (open) job instance
	 * @return the new job_instance_id
	 */
	public static long insertStatus(Connection conn, String jobName, String workItem, String hostName, int hostPid,
			Timestamp startedAt, Timestamp endedAt, Integer returnCode, int countOutput) throws SQLException {
		String sql = "insert into " + SCHEMA + ".job_instance_status "
				+ "(job_instance_id, job_name, job_guid, work_item, host_name, host_pid, job_started_at, job_ended_at, return_code, count_input, count_output, count_updated, count_rejected, count_deleted) "
				+ "values (" + SEQUENCE_EXPRESSION + ",?,?,?,?,?,?,?,?,0,?,0,0,0) returning job_instance_id";
		try (PreparedStatement ps = conn.prepareStatement(sql)) {
			ps.setString(1, jobName);
			ps.setString(2, UUID.randomUUID().toString());
			ps.setString(3, workItem);
			ps.setString(4, hostName);
			ps.setInt(5, hostPid);
			ps.setTimestamp(6, startedAt);
			ps.setTimestamp(7, endedAt);
			if (returnCode != null) {
				ps.setInt(8, returnCode);
			} else {
				ps.setNull(8, java.sql.Types.INTEGER);
			}
			ps.setInt(9, countOutput);
			try (ResultSet rs = ps.executeQuery()) {
				rs.next();
				return rs.getLong(1);
			}
		}
	}

	/**
	 * @return the status row as map with lower case column names or null if it does not exist
	 */
	public static Map<String, Object> readStatus(Connection conn, long jobInstanceId) throws SQLException {
		try (PreparedStatement ps = conn.prepareStatement("select * from " + SCHEMA + ".job_instance_status where job_instance_id = ?")) {
			ps.setLong(1, jobInstanceId);
			try (ResultSet rs = ps.executeQuery()) {
				if (rs.next() == false) {
					return null;
				}
				Map<String, Object> row = new HashMap<>();
				for (int i = 1; i <= rs.getMetaData().getColumnCount(); i++) {
					row.put(rs.getMetaData().getColumnName(i).toLowerCase(), rs.getObject(i));
				}
				return row;
			}
		}
	}

	/**
	 * @return counter rows as "type:name=value", ordered by type and name
	 */
	public static List<String> readCounters(Connection conn, long jobInstanceId) throws SQLException {
		List<String> list = new ArrayList<>();
		try (PreparedStatement ps = conn.prepareStatement("select counter_type, counter_name, counter_value from " + SCHEMA
				+ ".job_instance_counters where job_instance_id = ? order by counter_type, counter_name")) {
			ps.setLong(1, jobInstanceId);
			try (ResultSet rs = ps.executeQuery()) {
				while (rs.next()) {
					list.add(rs.getString(1) + ":" + rs.getString(2) + "=" + rs.getInt(3));
				}
			}
		}
		return list;
	}

	/**
	 * Removes all rows of the given job names (status and counters).
	 */
	public static void deleteJobs(Connection conn, List<String> jobNames) throws SQLException {
		if (conn == null || conn.isClosed() || jobNames.isEmpty()) {
			return;
		}
		try (PreparedStatement psCounters = conn.prepareStatement("delete from " + SCHEMA + ".job_instance_counters where job_instance_id in (select job_instance_id from "
				+ SCHEMA + ".job_instance_status where job_name = ?)");
			 PreparedStatement psStatus = conn.prepareStatement("delete from " + SCHEMA + ".job_instance_status where job_name = ?")) {
			for (String jobName : jobNames) {
				psCounters.setString(1, jobName);
				psCounters.executeUpdate();
				psStatus.setString(1, jobName);
				psStatus.executeUpdate();
			}
		}
	}

	public static Timestamp minutesAgo(int minutes) {
		return new Timestamp(System.currentTimeMillis() - minutes * 60_000L);
	}

}
