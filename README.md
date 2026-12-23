# Talend User Components tJobInstance* suite

Talend user components to monitor job runs in a database table, the basis of the cimt framework for batch jobs.

Every run of a job gets an entry in the table `JOB_INSTANCE_STATUS`: a unique job instance ID, start and end time, return code and error messages, host and process ID, key figures of the moved data, the processed work item and the processed time and value range. Later runs use this information for incremental loads, restarts and to avoid parallel runs.

## Components

| Component | Purpose | Documentation |
|---|---|---|
| tJobInstanceStart | Registers the start of a job run (inserts the entry) and provides information about the previous run. Optional singleton check. | [doc/tJobInstanceStart.md](doc/tJobInstanceStart.md) |
| tJobInstanceEnd | Completes the entry at the end of the run: end time, return code, error messages, counters, job result, time and value range. | [doc/tJobInstanceEnd.md](doc/tJobInstanceEnd.md) |
| tJobDataRangeScanner | Scans a data flow for minimum and maximum values and stores them as time range or value range of the run. | [doc/tJobDataRangeScanner.md](doc/tJobDataRangeScanner.md) |
| tJobInstanceLiveCheck | Checks whether runs that are still "running" according to the table really have a living process, and closes the entries of killed runs. | [doc/tJobInstanceLiveCheck.md](doc/tJobInstanceLiveCheck.md) |

All components are in the palette group **Management**. tJobInstanceStart and tJobInstanceLiveCheck bring the libraries; tJobInstanceEnd and tJobDataRangeScanner need a tJobInstanceStart in the same job.

Further reading: [Talend Job Design Best Practices](doc/talend_job_design_topics.md) (transactions, error handling, execution order of triggers, typical pitfalls, deployment, documentation).

## How the components work together

![Simple job monitoring](doc/tJobInstance_scenario_simple.png)

1. `tPrejob` opens the connection to the database with the monitoring tables and starts **tJobInstanceStart**. It inserts the entry and returns the job instance ID and, if requested, the data of the previous run (e.g. the end of the processed time range).
2. The job does its work. It can write the job instance ID into every processed row and pass its flows through **tJobDataRangeScanner** to measure the processed range.
3. `tPostjob` starts **tJobInstanceEnd**. It collects return code and error messages of the job, sums up the counters (typically `NB_LINE` of the input and output components) and updates the entry with the end time.
4. A separate small job with **tJobInstanceLiveCheck** runs regularly on every job server. If a job was killed before tJobInstanceEnd could run, its entry would stay "running" forever. The live check detects that the process no longer exists and closes the entry with return code 999 and the message *Process died*.

Features in short:

- unique numeric ID per run, to mark all data processed by the run,
- start and end time, return code and all error messages,
- host and OS process ID of the run,
- incremental loading and restarts, based on the previous run (optionally only successful runs, runs with data, or runs of the same work item),
- key figures about read, written, updated, rejected and deleted rows, optionally as named counters,
- minimum and maximum of time and value columns in a flow,
- peak memory usage of the run,
- detection of parallel runs (also per work item).

## Database setup

### Choice of the database

Use an OLTP database. The tables receive many single inserts and updates from simultaneously running jobs. Column-oriented or distributed databases (e.g. Teradata, the Infobright engine of MySQL) are often slow for this or lock the whole table, which can cause significant performance problems.

Well-tested databases: PostgreSQL, MySQL (MyISAM or InnoDB), Oracle, IBM DB2, H2. Create a separate schema, e.g. `dwh_manage` or `dwh_meta`.

### Create table scripts

The scripts are part of the project:

| Database | Script | Job instance ID |
|---|---|---|
| PostgreSQL | [create_table_pgsql.sql](src/main/resources/create_table_pgsql.sql) | sequence `dwh_manage.seq_job_instance_id` |
| MySQL | [create_table_mysql.sql](src/main/resources/create_table_mysql.sql) | auto increment |
| Oracle | [create_table_oracle.sql](src/main/resources/create_table_oracle.sql) | sequence `SEQ_JOB_INSTANCE_ID` |
| IBM DB2 | [create_table_db2.sql](src/main/resources/create_table_db2.sql) | sequence `dwh_manage.seq_job_instance_id` |
| Exasol | [create_table_exasol.sql](src/main/resources/create_table_exasol.sql) | identity column |

With a sequence, set the *Sequence expression* in the advanced settings of tJobInstanceStart. With an auto increment or identity column, enable *Job instance ID is auto increment*. In large projects it can help to change the defaults of these settings directly in `tJobInstanceStart_java.xml`.

Table and schema names can be changed in the advanced settings of tJobInstanceStart and tJobInstanceLiveCheck. Older releases used slightly different table names (e.g. `JOB_INSTANCES`) with the same structure; configure the old name if you keep such a table.

### Table JOB_INSTANCE_STATUS

| Column | Type | Written by | Description |
|---|---|---|---|
| `JOB_INSTANCE_ID` | bigint | Start | Primary key, from a sequence, an auto increment column or generated. |
| `PROCESS_INSTANCE_ID` | bigint | Start | `JOB_INSTANCE_ID` of the root job (or parent job) if the job runs as child job, otherwise 0. |
| `PROCESS_INSTANCE_NAME` | varchar(255) | Start | Name of the whole process. |
| `JOB_NAME` | varchar(255) | Start | Job name; all lookups of previous runs use it. |
| `JOB_PROJECT` | varchar(128) | Start | Talend project. |
| `JOB_INFO` | varchar(512) | Start | `project/job-version:context`. |
| `JOB_DISPLAY_NAME` | varchar(255) | Start | Task name. |
| `JOB_GUID` | varchar(100) | Start | Talend PID of the run. |
| `JOB_EXT_ID` | varchar(255) | – | Reserved for an external ID, not set by the components. |
| `ROOT_JOB_GUID` | varchar(100) | Start | Talend PID of the root job. |
| `WORK_ITEM` | varchar(1024) | Start | Processed work item. |
| `TIME_RANGE_START`, `TIME_RANGE_END` | timestamp | Start, End | Processed time range. |
| `VALUE_RANGE_START`, `VALUE_RANGE_END` | varchar(512) | Start, End | Processed value range. |
| `JOB_STARTED_AT` | timestamp | Start | Start of the run. |
| `JOB_ENDED_AT` | timestamp | End, LiveCheck | End of the run; `null` while the run is active. |
| `JOB_RESULT` | varchar(1024) | End | Job result, e.g. a created file. |
| `COUNT_INPUT`, `COUNT_OUTPUT`, `COUNT_UPDATED`, `COUNT_REJECTED`, `COUNT_DELETED` | integer | End | Sums of the counters. |
| `RETURN_CODE` | integer | End, LiveCheck | Return code; 999 for died processes. |
| `RETURN_MESSAGE` | varchar(1024) | End, LiveCheck | Collected error messages. |
| `HOST_NAME` | varchar(255) | Start | Host of the run. |
| `HOST_PID` | integer | Start | OS process ID of the run. |
| `HOST_USER` | varchar(128) | Start | OS user of the run. |

### Table JOB_INSTANCE_COUNTERS

Written by tJobInstanceEnd with *Save named counters*.

| Column | Type | Description |
|---|---|---|
| `JOB_INSTANCE_ID` | bigint | Related job instance. |
| `COUNTER_NAME` | varchar(128) | Name of the counter as set in tJobInstanceEnd. |
| `COUNTER_TYPE` | varchar(20) | `input`, `output`, `update`, `reject` or `delete`. |
| `COUNTER_VALUE` | integer | Value of the counter. |

## Checklist

- Use an OLTP database and a separate schema for the tables (see above).
- Decide how `JOB_INSTANCE_ID` is created: a database sequence (preferred) or an auto increment column, and configure tJobInstanceStart accordingly.
- Start tJobInstanceStart in `tPrejob` and tJobInstanceEnd in `tPostjob`.
- For long running jobs, let tJobInstanceEnd use a separate connection or a connection pool, to avoid problems with connections closed by the server.
- Run a job with tJobInstanceLiveCheck regularly on every job server, especially if you use the singleton check.

## Installation

The built components can be obtained in the [Releases section](https://github.com/jlolling/talendcomp_tJobInstance/releases). To build them yourself, run `mvn clean install`: the `install` phase assembles the components and copies them into the folder given by the property `custom_component_folder` in `~/.m2/settings.xml`. Register this folder in Talend Studio as user component folder (**Window → Preferences → Talend → Components**).

The components need Java 17 (Talend 8 or [Talaxie](https://talaxie.github.io/) ([talaxie.deilink.fr](https://talaxie.deilink.fr))).
