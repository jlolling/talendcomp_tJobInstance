# tJobDataRangeScanner

Scans a data flow for the minimum and maximum of selected columns and stores them as time range or value range of the current job run.

> **Applies to:** component version 8.20 (`pom.xml`), code state December 2026.
> The component has no own libraries (`noJars`): the job must contain [tJobInstanceStart](tJobInstanceStart.md), which brings them.

## How it works

- Palette: **Management**. The component sits inside a flow (one input, at most one output) and passes every row on unchanged. The output has the same schema as the input; Talend Studio assigns the incoming row to the output (the component propagates its schema, `DATA_AUTO_PROPAGATE`). The flow can also end at the scanner.
- For every row it compares the configured columns with the current range of the job run that tJobInstanceStart has created:
  - **Time range:** the smallest date becomes `TIME_RANGE_START`, the largest `TIME_RANGE_END`.
  - **Value range:** the smallest value becomes `VALUE_RANGE_START`, the largest `VALUE_RANGE_END`. Numbers (`Integer`, `Long`, `Short`, `Byte`, `Double`, `Float`, `BigDecimal`) are compared numerically, `String` lexicographically, `Character` by its code. The result is stored as text.
  - `null` values are ignored.
- The range starts with the values given in tJobInstanceStart (if any) and grows over all rows, also over several iterations of the subjob.
- [tJobInstanceEnd](tJobInstanceEnd.md) writes the range into `JOB_INSTANCE_STATUS` (`TIME_RANGE_START`, `TIME_RANGE_END`, `VALUE_RANGE_START`, `VALUE_RANGE_END`), unless its own range settings override it. The next run reads the values as `PREV_TIME_RANGE_*` and `PREV_VALUE_RANGE_*` from tJobInstanceStart.
- If tJobInstanceStart has not created an entry, the component does not scan, but the rows are still passed on.

## Basic settings

| Setting | Parameter | Description |
|---|---|---|
| Job instance start component | `JOB_START_COMP` | The tJobInstanceStart component of this job. |
| Schema | `SCHEMA` | Schema of the flow. Synchronize it with the incoming flow; it provides the columns for the table below. |
| Configure extraction | `RANGE_CONFIG` | One line per schema column with the choice *Scan for*: `----` (ignore), *Time range* or *Value range*. |

There is only one time range and one value range per job run. If several columns are set to the same range, all of them contribute to the same minimum and maximum. For a value range use columns of the same kind: a numeric column fails if the range already contains a non-numeric text (e.g. from the value range of tJobInstanceStart).

## Return values

| Return value | Type | Description |
|---|---|---|
| `CURR_TIME_RANGE_START` | Date | Current minimum of the time range. |
| `CURR_TIME_RANGE_END` | Date | Current maximum of the time range. |
| `CURR_VALUE_RANGE_START` | String | Current minimum of the value range. |
| `CURR_VALUE_RANGE_END` | String | Current maximum of the value range. |
| `HAS_VALUES` | Boolean | `true` if at least one row has passed in the current iteration. |
| `NB_LINE` | Integer | Number of rows in the current iteration. |
| `NB_LINE_AGGREGATED` | Integer | Number of rows over all iterations. |
| `ERROR_MESSAGE` | String | Error message if the check of a column failed, e.g. *"check column ts for time range failed: ..."*. |

The `CURR_*` values are only set for ranges that are configured.

## Scenario

![Scanner in a flow and its extraction configuration](tJobDataRangeScanner_basic.png)

The flow from `tPostgresqlInput_1` passes the scanner before it is written into a file. The column `ts` is scanned for the time range, `quarter` and `the_year` for the value range. At the end tJobInstanceEnd stores the ranges. The next run can select only newer data with `PREV_TIME_RANGE_END` (see [tJobInstanceStart, scenario 3](tJobInstanceStart.md#scenario-3-incremental-load)), and the ranges can be used to check the quality of a run.
