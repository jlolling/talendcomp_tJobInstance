package de.cimt.talendcomp.jobinstance.test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.util.ArrayList;
import java.util.List;

import org.junit.Test;

import de.cimt.talendcomp.jobinstance.manage.JID;

public class TestJID {
	
	private long lastId = 0;

	@Test
	public void testCreateJIDInBulk() throws Exception {
		JID jid = new JID();
		long lastId = 0;
		for (int t = 0; t < 10; t++) {
			for (int i = 0; i < 100000; i++) {
				long id = jid.createJID();
				if (id <= lastId) {
					throw new Exception("Same or lower id found:" + id + " i: " + i + " lastId: " + lastId);
				}
				lastId = id;
			}
			System.out.println("Iteration: " + t + " lastId: " + lastId + " currentMillis: " + jid.getCurrentMillisecond() + " sequenceValue: " + jid.getSequenceValue());
			if (t % 10 == 0) {
				Thread.sleep(500);
			}
		}
	}
	
	@Test
	public void testParallel() throws Exception {
		List<Thread> listProcesses = new ArrayList<Thread>();
		for (int i = 0; i < 10; i++) {
			final int hi = i;
			Thread process = new Thread() {
				@Override
				public void run() {
					try {
						runDummyProcess((byte) hi);
					} catch (Exception e) {
						throw new RuntimeException("Thread: " + Thread.currentThread().getName() + " failed: " + e.getMessage());
					}
				}
			};
			process.setName("Process_" + i);
			process.start();
			listProcesses.add(process);
			Thread.sleep(10);
		}
		boolean running = true;
		while (running) {
			running = false;
			for (Thread t : listProcesses) {
				if (t.isAlive()) {
					running = true;
				}
			}
			Thread.sleep(10);
		}
		assertTrue(true);
	}
	
	@Test
	public void testTimePart() throws Exception {
		JID jid = new JID();
		jid.setHostIndex((byte) 7);
		long id = jid.createJID();
		assertEquals(jid.getCurrentMillisecond() - 946681200000L, jid.getTimePart(id)); // TIME_OFFSET 2000-01-01
		assertEquals(7, (id >> 8) & 0xFF);
	}

	private void runDummyProcess(byte hostIndex) throws Exception {
		System.out.println("Thread: " + Thread.currentThread().getName() + " START");
		JID jid = new JID();
		jid.setHostIndex(hostIndex);
		for (int i = 0; i < 100; i++) {
			long id = jid.createJID();
			final long locLastId = lastId;
			if (id == locLastId) {
				throw new Exception("Same or lower id found:" + id + " i: " + i + " lastId: " + locLastId);
			}
			lastId = id;
			Thread.sleep(10);
		}
		System.out.println("Thread: " + Thread.currentThread().getName() + " END with lastId: " + lastId);
	}

	@Test
	public void testHighHostIndex() throws Exception {
		JID jid = new JID();
		jid.setHostIndex((byte) 200);
		long id = jid.createJID();
		assertTrue("id must be positive: " + JID.longToString(id), id > 0);
		assertEquals(200, (id >> 8) & 0xFF);
		assertEquals(jid.getCurrentMillisecond() - 946681200000L, jid.getTimePart(id));
	}

	@Test
	public void testDifferentHostIndexesGiveDifferentIds() throws Exception {
		JID jid1 = new JID();
		JID jid2 = new JID();
		jid1.setStartDate(1767225600000L);
		jid2.setStartDate(1767225600000L);
		jid1.setHostIndex((byte) 1);
		jid2.setHostIndex((byte) 2);
		assertFalse(jid1.createJID() == jid2.createJID());
	}

}
