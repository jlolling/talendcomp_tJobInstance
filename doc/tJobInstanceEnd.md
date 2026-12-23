# tJobInstanceEnd

Completes the entry that [tJobInstanceStart](tJobInstanceStart.md) has written into `JOB_INSTANCE_STATUS`: end time, return code, error messages, counters, job result and the processed time and value range.

> **Applies to:** component version 8.20 (`pom.xml`), code state December 2026.
> The component has no own libraries (`noJars`): the job must contain tJobInstanceStart, which brings them. Database setup and table structure are described in the [README](../README.md).

## How it works

- Palette: **Management**. No data flow. Place it in `tPostjob`: then it also runs after errors and records them.
- It takes the instance created by the chosen tJobInstanceStart.
  - If the singleton check of tJobInstanceStart has prevented the entry (*Prevent creating a job-instance-status entry*), there is nothing to update: tJobInstanceEnd prints a note to `System.err` and does nothing else.
  - If tJobInstanceStart has not created an entry for another reason (e.g. a database problem), tJobInstanceEnd throws *"The tJobInstanceStart component was not initialized most likely because of problems with the related database connection."*
- Return code and message are collected from the `globalMap` at the end of the job:
  - If a `tDie` has set a `*_DIE_CODE` other than 0, this code is the return code and its message is part of the return message (except the message *"the end is near"*).
  - Every `*_ERROR_MESSAGE` in the `globalMap` is added to the return message as `<component>:<message>`. For `tRunJob` components the child return code and stack trace are added as well.
  - A key `OVERRIDE_DIE_CODE` (Integer, not 0) in the `globalMap` replaces the return code; the messages are not collected then.
  - With *Check if all components finished successfully*, a run with return code 0 gets return code 1 and the message *"Error in component ..."* if any component did not finish successfully.
- The collected return code also becomes the exit code of the job.
- The `UPDATE` sets `JOB_ENDED_AT` to the current time and writes all values. With *Save named counters* the named counters are written into `JOB_INSTANCE_COUNTERS` (counters written before for the same job instance are replaced).
- With *Print counters to stdout* the counters are also printed to the console, before the update. Then they appear in the log of the job run, e.g. in the TAC under *Display last execution details*.
- All statements run in auto commit mode.

## Basic settings

| Setting | Parameter | Description |
|---|---|---|
| Job instance start component | `JOB_START_COMP` | The tJobInstanceStart component of this job. |
| Use separate connection | `USE_SEPARATE_CONNECTION` | Use another connection than tJobInstanceStart. Recommended for long running jobs, where the connection of the start could have been closed by the server. Default: false. |
| Use data source (connection pool) for the separate connection | `USE_DATA_SOURCE` | Take the separate connection from a data source. Visible with *Use separate connection*. Default: false. |
| Data source alias | `DATA_SOURCE_ALIAS` | Alias of the data source. Default: `"dwh_meta"`. |
| Connection | `CONNECTION` | Separate connection component. It must be a **different** component than the one used by tJobInstanceStart (otherwise a warning is printed). |
| Job result | `JOB_RESULT` | Text stored in `JOB_RESULT`, e.g. the path of a created file. The next run can read it as `PREV_RESULT_ITEM`. Optional. |
| Time range start / end | `TIME_RANGE_START`, `TIME_RANGE_END` | Time range the job has processed (`Date` or milliseconds as `Long`). The end can be the starting point of the next run. Empty values keep the values of tJobInstanceStart or of [tJobDataRangeScanner](tJobDataRangeScanner.md). |
| Value range start / end | `VALUE_RANGE_START`, `VALUE_RANGE_END` | Value range the job has processed (any type, stored as text). Empty values keep the current values. |
| Save named counters | `SAVE_NAMED_COUNTERS` | Write every counter with a name additionally into `JOB_INSTANCE_COUNTERS` (`COUNTER_NAME`, `COUNTER_TYPE` = `input`, `output`, `update`, `reject` or `delete`, `COUNTER_VALUE`). Counters with the same name and type are summed. Default: false. |
| Print counters to stdout | `PRINT_COUNTERS` | Print the total counters and every named counter to `stdout` (see the example below). Works without *Save named counters*: the named counters are then only printed, not written into the table. Default: false. |
| Delete previous job instances by work item | `CLEANUP_BY_WORKITEM` | After a successful run, delete earlier finished and successful entries of the same job name with the same work item. Use it if `JOB_INSTANCE_STATUS` should show the current state per work item and a new run replaces the data of the previous one. "Successful" means a return code in the *OK Result Codes* of tJobInstanceStart (default 0). Only applies if the current run has return code 0 and a work item. Default: false. |
| Close connection | `CLOSE_CONNECTION` | Close the connection(s) after the update: the connection of tJobInstanceStart and, if used, the separate connection. Default: true. |
| Check if all components finished successfully | `CHECK_ALL_COMPONENTS_FINISHED` | See above. Detects errors that neither a `tDie` nor an error message reports. Default: true. |
| Input counters | `INPUTS` | Table with the columns *Input counter* (Java expression, typically the `NB_LINE` of an input component), *Add* (uncheck to subtract) and *Name*. The sum is written into `COUNT_INPUT`. |
| Output counters | `OUTPUTS` | Same for `COUNT_OUTPUT` (e.g. `NB_LINE_INSERTED`). |
| Update counters | `UPDATES` | Same for `COUNT_UPDATED`. |
| Reject counters | `REJECTS` | Same for `COUNT_REJECTED`. |
| Delete counters | `DELETES` | Same for `COUNT_DELETED`. |

Counter expressions must return a number; `null` is ignored. Example: `((Integer) globalMap.get("tDBOutput_1_NB_LINE_INSERTED"))`. If a job has several outputs, give the counters names and enable *Save named counters* to keep the individual values.

Output of *Print counters to stdout*, with the named input counters `customers` and `orders` and a named reject counter `orders`:

```
tJobInstanceEnd_1: Counters of job instance 4711 (job: load_orders):
  input: 95
  output: 90
  update: 0
  reject: 10
  delete: 0
  input [customers]: 60
  input [orders]: 35
  reject [orders]: 10
```

The first five lines are the totals written into `JOB_INSTANCE_STATUS`, then follow the named counters in the order of the tables in the settings.

![tJobInstanceEnd with a separate connection in tPostjob](tJobInstanceEnd_with_conn.png)

## Return values

| Return value | Type | Description |
|---|---|---|
| `RETURN_CODE` | Integer | Return code of the job as written into the table. |
| `RETURN_MESSAGE` | String | Collected messages of all failed components. |
| `INPUT_COUNTER` | Integer | Sum of the input counters. |
| `OUTPUT_COUNTER` | Integer | Sum of the output counters. |
| `UPDATE_COUNTER` | Integer | Sum of the update counters. |
| `REJECT_COUNTER` | Integer | Sum of the reject counters. |
| `DELETE_COUNTER` | Integer | Sum of the delete counters. |
| `TIME_RANGE_START` | Date | Time range start as written. |
| `TIME_RANGE_END` | Date | Time range end as written. |
| `STRING_VALUE_RANGE_START` | String | Value range start as written. |
| `STRING_VALUE_RANGE_END` | String | Value range end as written. |
| `DELETED_PREVIOUS_JOB_INSTANCES` | Integer | Number of entries deleted by *Delete previous job instances by work item*. |
| `MEMORY_AVAILABLE` | Long | Maximum memory available to the JVM in bytes (`-Xmx`). Only with *Memory Usage Monitoring* in tJobInstanceStart, otherwise 0. |
| `MEMORY_MAX_USED` | Long | Maximum used memory in bytes. Child jobs started with `tRunJob` (not as independent process) share the JVM and are included. |
| `MEMORY_MAX_USED_PERCENTAGE` | Double | Maximum used memory in percent of the available memory (0 to 100). |
| `ERROR_MESSAGE` | String | Error message if the update failed. |

With *Memory Usage Monitoring* the component also logs the available memory, the maximum used memory and the time the maximum was reached.

## Notes

- The return code of the job is taken from `tDie` and the error state of the components. Return codes in `JOB_INSTANCE_STATUS` written by [tJobInstanceLiveCheck](tJobInstanceLiveCheck.md) for killed processes are 999 with the message *"Process died"*.
- The cleanup by work item never deletes running entries (`JOB_ENDED_AT` is null) or entries with a higher ID than the current one.
