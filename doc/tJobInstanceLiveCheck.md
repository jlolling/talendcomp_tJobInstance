# tJobInstanceLiveCheck

Finds job runs in `JOB_INSTANCE_STATUS` that look as if they are still running (no end time) but whose process no longer exists, and closes these entries.

> **Applies to:** component version 8.14 (`pom.xml`), code state December 2026.
> Database setup and table structure are described in the [README](../README.md).

## Why

[tJobInstanceEnd](tJobInstanceEnd.md) writes the end time of a run. If the process is killed (operating system, out of memory, `kill -9`, server restart), tJobInstanceEnd never runs and the entry stays "running" forever. This disturbs reports, and the singleton check of [tJobInstanceStart](tJobInstanceStart.md) would block every further run of the job. tJobInstanceLiveCheck cleans up such entries.

## How it works

- Palette: **Management**. The component has no input flow and an optional output flow.
- It determines the host it runs on (host name as reported by the JVM, the same value tJobInstanceStart writes into `HOST_NAME`).
- It reads all entries of **this host** with `JOB_ENDED_AT` null and `JOB_STARTED_AT` older than the configured delay.
- It reads the list of running OS process IDs:
  - Unix (every OS that is not Windows): command `ps -eo pid=`, PID pattern `([0-9]{1,9})`.
  - Windows: command `tasklist /fo list`, PID pattern `PID[:\s]*([0-9]{1,9})`.
- Every entry whose `HOST_PID` is not in the list is closed: `JOB_ENDED_AT` = now, all counters 0, `RETURN_CODE` = **999**, `RETURN_MESSAGE` = **'Process died'**.
- The closed entries are sent to the output flow, one row per entry.

Because only entries of the own host can be checked, the job with this component has to run **on every job server**, frequently (e.g. every few minutes).

## Basic settings

| Setting | Parameter | Description |
|---|---|---|
| Use data source (connection pool) | `USE_DATA_SOURCE` | Take the connection from a data source. Default: false. |
| Data source alias | `DATA_SOURCE_ALIAS` | Alias of the data source. Default: `"dwh_meta"`. |
| Use the alias also as database/schema name | `USE_DATA_SOURCE_ALIAS_AS_DBNAME` | Use the alias as schema name, unless a schema is set in the advanced settings. Default: true. |
| Connection | `CONNECTION` | Connection component pointing to the database with the tables. Visible without *Use data source*. |
| Close connection | `CLOSE_CONNECTION` | Close the connection at the end. Visible only with *Use data source*, where the connection is always closed (returned to the pool). With a connection component the stored value (default true) applies, so the connection is closed. |
| Schema | `SCHEMA` | Read-only schema of the output flow, see below. |
| Delay of Job Start Time for Dead-Check in s | `DELAY_START_TIME_FOR_DEAD_CHECK` | Only entries started more than this number of seconds ago are checked. Avoids closing runs that have just been registered. Default: 0. |

The schema of the tables is determined as in tJobInstanceStart (advanced setting, data source alias, or the connection component), see [Schema of the tables](tJobInstanceStart.md#schema-of-the-tables).

## Advanced settings

| Setting | Parameter | Description |
|---|---|---|
| Schema | `SCHEMA_NAME` | Schema of the table. |
| Table for job instances | `TABLE_NAME` | Name of the status table. Empty means `JOB_INSTANCE_STATUS`. |
| Alternative Unix command to get the process list | `ALTERNATIVE_UNIX_COMMAND` | Replaces `ps -eo pid=`. The command is split at white space; no shell is used, so pipes are not possible. |
| Regex to extract the PID from unix command output | `ALTERNATIVE_UNIX_PID_PATTERN` | Regular expression applied to every output line; the first group must contain the PID. |
| Alternative Windows command to get the process list | `ALTERNATIVE_WINDOWS_COMMAND` | Replaces `tasklist /fo list`. |
| Regex to extract the PID from windows command output | `ALTERNATIVE_WINDOWS_PID_PATTERN` | As above for Windows. |

If the command returns nothing or no PID can be extracted, the component fails with an error message containing the command output. This protects against closing all entries because of a broken process list.

## Output schema

| Column | Type | Description |
|---|---|---|
| `JOB_INSTANCE_ID` | Long | ID of the closed entry. |
| `JOB_NAME` | String | Job name. |
| `JOB_TALEND_PID` | String | Talend PID (`JOB_GUID`). |
| `JOB_HOST_NAME` | String | Host name. |
| `JOB_HOST_PID` | Integer | OS process ID that no longer exists. |
| `JOB_STARTED_AT` | Date | Start time. |
| `JOB_WORK_ITEM` | String | Work item. |

## Return values

| Return value | Type | Description |
|---|---|---|
| `COUNT_RUNNING_PROCESSES` | Integer | Number of all processes on this host (Talend jobs or not). |
| `COUNT_RUNNING_JOB_INSTANCES` | Integer | Number of entries of this host that are declared as running. |
| `COUNT_BROKEN_JOB_INSTANCES` | Integer | Number of entries closed as died. |
| `HOST_NAME` | String | Host name used for the check. |
| `NB_LINE` | Integer | Number of rows sent to the output flow (only with output flow). |
| `ERROR_MESSAGE` | String | Error message if the check failed. |

## Scenario

![Live check job and output schema](tJobInstanceLiveCheck.png)

*The screenshot shows an older version: the setting "Last system start" no longer exists.*

A connection component triggers tJobInstanceLiveCheck with `OnSubjobOk`; the closed entries go to a `tLogRow`. Schedule this job on every job server. The return code 999 and the message *"Process died"* can be used by later jobs or reports to clean up data that the died runs left behind (select them by `JOB_INSTANCE_ID`, if the jobs write it into their data).

## Notes

- The host name must be the same for the job runs and the live check. Jobs running in containers report the container host name; a live check in another container cannot see their processes.
- Process IDs are reused by the operating system. A died run whose PID has been given to another process is not detected until that process ends.
