package de.cimt.talendcomp.jobinstance.manage;

/**
 * 64:    The top bit is always set to 0 to retain a positive integer
 * 63-17: The last 47 bits of the time in ms since 2000-01-01
 * 16-9:  Host index (0-255)
 * 8-1:   Sequence within the millisecond, starting with a random offset in the range of 0-99
 * 
 * @author jan.lolling@gmail.com
 *
 */
public class JID {
	
	private Long startDate = null;
	private long currentMillisecond = 0;
	private long lastMillisecond = 0;
	private long jid;
	private int sequenceValue = 1;
	private byte hostIndex = 0;
	private final long TIME_OFFSET = 946681200000l; // 2000-01-01 00:00:00
	
	public static final long mask47 =  Long.parseLong("11111111111111111111111111111111111111111111111", 2);
	public static final int mask8 = Integer.parseInt("11111111", 2);
	
	public synchronized long createJID() throws Exception {
		currentMillisecond = retrieveTimeInMillis();
		// 33  bit mask
		sequenceValue = setupSequenceWithinMilliSec();
		sequenceValue = sequenceValue & mask8;
		jid = currentMillisecond & mask47;
		jid = jid << 16;
		int hi = hostIndex & 0xFF; // byte is signed, 128-255 must not become negative
		hi = hi << 8;
		jid = jid | hi;
		jid = jid | sequenceValue;
		lastMillisecond = currentMillisecond;
		return jid;
	}
	
	public long getTimePart(long jobInstanceId) {
		return (jobInstanceId >> 16) & mask47;
	}
	
	private long retrieveTimeInMillis() {
		if (startDate != null) {
			return startDate - TIME_OFFSET;
		} else {
			return System.currentTimeMillis() - TIME_OFFSET;
		}
	}

	public static String longToString(long number) {
	    StringBuilder result = new StringBuilder();
	    for (int i = 63; i >= 0 ; i--) {
	        long mask = 1l << i;
	        result.append((number & mask) != 0 ? "1" : "0");
	        if (i % 4 == 0) {
	            result.append(" ");
	        }
	    }
	    result.replace(result.length() - 1, result.length(), "");
	    return result.toString();
	}
	
	public long getJID() {
		return jid;
	}
	
	@Override
	public String toString() {
		return jid + " bits: " + longToString(jid);
	}

	public void setStartDate(Long startDate) {
		if (startDate != null) {
			this.startDate = startDate;
		}
	}

	public synchronized int setupSequenceWithinMilliSec() throws InterruptedException {
		if (lastMillisecond < currentMillisecond) {
			sequenceValue = (int) (Math.random() * 100);
		} else {
			sequenceValue = sequenceValue + 1;
		}
		if (sequenceValue >= mask8) {
			Thread.sleep(1);
			// rerun getting the current time
			currentMillisecond = retrieveTimeInMillis();
			sequenceValue = 1;
		}
		return sequenceValue;
	}

	public long getCurrentMillisecond() {
		return currentMillisecond + TIME_OFFSET;
	}

	public int getSequenceValue() {
		return sequenceValue;
	}

	public byte getHostIndex() {
		return hostIndex;
	}

	public void setHostIndex(byte hostIndex) {
		this.hostIndex = hostIndex;
	}

}