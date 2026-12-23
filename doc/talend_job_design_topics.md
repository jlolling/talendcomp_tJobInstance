# Talend Job Design Best Practices

Recommendations for the design of Talend jobs, collected in projects of cimt ag. Converted from the slide deck `talend_job_design_topics.pdf` (December 2019).

> The deck was written for Talend 6/7 with the Talend Administration Center (TAC), SVN and Nexus. The general rules still apply; the parts about release management and deployment describe that infrastructure.

## Contents

1. [Parameters to steer the job](#1-parameters-to-steer-the-job)
2. [Naming conventions](#2-naming-conventions)
3. [Transaction handling](#3-transaction-handling)
4. [Error handling](#4-error-handling)
5. [Understanding the job code structure](#5-understanding-the-job-code-structure)
6. [Typical pitfalls](#6-typical-pitfalls)
7. [Release management](#7-release-management)
8. [Deployment / external resources](#8-deployment--external-resources)
9. [Documentation](#9-documentation)

## 1. Parameters to steer the job

- A job gets its context parameters from several sources; the last write wins:
  - value set in the job's own context settings,
  - value passed from the parent `tRunJob` with *Transmit whole context*,
  - value set explicitly in the context parameters of the parent `tRunJob`,
  - value set in the TAC,
  - value read by the implicit context load.
- With *Transmit whole context*, variables are passed through a job even if that job does not define them.
- Context variables that steer a job or define the work to do should be set as prompt, with a description.
- If a context variable points to a file, give it the type *File*. Technically it is a `String`, but the prompt dialog offers a file chooser. The same applies to directories.
- Main jobs should use the implicit context load. Values can then be changed without redeploying the job and without Talend know-how.
- Put only static values into the context property file, like database credentials, but **never** variables that steer the job.

## 2. Naming conventions

- Never build separate items (e.g. database connections) per deployment layer (test, production).
  - Use context variables to switch the layer if necessary.
  - Use semantic names that describe the business purpose.
- Decide the project structure:
  - reference projects are a bad idea (at the time of writing),
  - separate operative and dispositive projects.
- Always use a start folder, so projects can be merged later.
- Use canonical names (depending on the purpose of the project):
  - source or target,
  - sub-descriptions,
  - functional name parts like `_main`, `_worker`, `_trigger`, `_check`.
- Use context variable names that are unique, e.g. not `host` but `dwh_db_host`.

## 3. Transaction handling

- Always try to run DML statements within transactions.
- Avoid creating static tables with Talend jobs; use dedicated scripts.
- Register the work as done only if the transaction has finished successfully (consider using the job instance framework, see [tJobInstanceStart](tJobInstanceStart.md)).
- Check which component needs its own database connection. Some databases cannot handle several open result streams on one connection at the same time (e.g. MySQL).
- Database components that need the same connection should reference a separate connection component. Such connections can be shared over several jobs to build one large transaction spanning several jobs. This is **not** recommended: avoid it where you can, it is complex and error prone.
- Use one unified approach in all your jobs.

### Example: the start

Open a connection at the beginning and do the work within the transaction.

![Job start: tPrejob, connections, tJobInstanceStart and the first subjobs](design_transaction_start.png)

### Example: the end

Commit at the end, or roll back if a subjob failed.

![Job end: subjobs, tMysqlCommit, tMysqlRollback and tDie](design_transaction_end.png)

The `OnSubjobError` triggers of all subjobs lead to the rollback followed by a `tDie`; the last subjob triggers the commit with `OnSubjobOk`. The registration (tJobInstanceStart/tJobInstanceEnd) uses its own connection, so it is not affected by the rollback.

## 4. Error handling

- Register the work as done only if the transaction has finished successfully (consider using the job instance framework).
- Define error codes, for example:
  - technical error ("unknown error"),
  - input data error (rejects or no data),
  - resource error (connections broken),
  - output error (SQL constraints violated).
- For complex process structures consider a dedicated table that holds the status of all items to process, including the error state and the number of attempts.

## 5. Understanding the job code structure

Every component consists of **three** parts:

1. **BEGIN**: initiates the necessary resources and opens a loop if needed.
2. **MAIN**: processes the data within a flow.
3. **END**: sends final data and closes the resources.

Caution with *Iterate*:

- *Iterate* can be compared to a for-each loop.
- The part connected by *Iterate* is executed once for every item found in the set.
- Keep in mind that the data flow differs from what it may seem at first sight: the iterated part finishes last.

### OnSubjobOk, OnComponentOk and If

![Subjob with tFileInputDelimited, tAggregateRow and tLogRow and three triggers](design_triggers.png)

The code of a subjob is generated like this: the BEGIN parts run from the last component to the first, then the MAIN parts in flow order, then the END parts in flow order, all inside one `try` block. `OnSubjobOk` follows after the block:

```
try {
    B3 B2 B1   M1 M2 M3   E1 E2 E3
} catch {
}
OnSubjobOk
```

![The whole subjob is finished before OnSubjobOk fires](design_triggers_subjob.png)

- `OnSubjobOk` fires only after the whole subjob (here *SUBJOB 1*) has finished.
- `OnComponentOk` fires directly after the component (here `tLogRow_1`) has finished, i.e. after its END part, while the rest of the subjob may still be running.
- An `If` trigger fires, like `OnComponentOk`, directly after the component has finished.
- You cannot rely on the order between triggers of different types. You can change the order of several triggers of the same type.

### Iterate

![tJSONDocOpen with three tJSONDocInput connected by Iterate](design_iterate_job.png)

Execution order of this job:

```
**************************
begin tJSONDocOpen_1
main tJSONDocOpen_1
**************************
begin tLogRow_1
begin tJSONDocInput_1
main tJSONDocInput_1
main tLogRow_1
begin tLogRow_2
begin tJSONDocInput_2
main tJSONDocInput_2
main tLogRow_2
begin tLogRow_3
begin tJSONDocInput_3
main tJSONDocInput_3
main tLogRow_3
end tJSONDocInput_3
end tLogRow_3
end tJSONDocInput_2
end tLogRow_2
end tJSONDocInput_1
end tLogRow_1
end tJSONDocOpen_1
**************************
```

The iterated parts are nested: the first subjob ends last.

![The same job with tJava components between the iterations](design_iterate_job_with_java.png)

With `tJava` components in between, connected by *Iterate* and `OnComponentOk`, the order becomes:

```
#### tJSONDocOpen_1 ####
begin tJSONDocOpen_1
main tJSONDocOpen_1
begin tLogRow_1
begin tJSONDocInput_1
main tJSONDocInput_1
main tLogRow_1
begin tJava_1
main tJava_1
end tJava_1 --> tJSONDocInput_2
end tJSONDocInput_1
end tLogRow_1
#### tJSONDocInput_2 ####
begin tLogRow_2
begin tJSONDocInput_2
main tJSONDocInput_2
main tLogRow_2
begin tJava_2
main tJava_2
end tJava_2 --> begin tJSONDocInput_3
end tJSONDocInput_2
end tLogRow_2
#### tJSONDocInput_3 ####
begin tLogRow_3
begin tJSONDocInput_3
main tJSONDocInput_3
main tLogRow_3
end tJSONDocInput_2
end tLogRow_2
```

- Be careful about the order in which the generated Java methods are called.
- Like with *Iterate*, the data flow is not what it seems at first sight.

## 6. Typical pitfalls

### tMap: incompatible types

- Reading a nullable field and assigning it to a non-nullable field:
  - can cause a `NullPointerException`, because Java unboxes the object types into primitive types;
  - check the code mentioned in the stack trace, find the field name and check the nullable state in the schemas.
- Different data types:
  - can only be recognized in the code view, because of compile errors;
  - solution 1: `tConvertType`. Be aware that `tConvertType` expects exactly the same column names (case sensitive) in input and output;
  - solution 2: use routines to convert the values.
- Lookups overloading the memory:
  - only load the columns needed in a lookup;
  - select the lookup rows reasonably.

### Database components

- The default of *Die on error* is off:
  - the job survives whatever error happens, and the result can be unpredictable;
  - **always** switch this option on.
- Batch mode in output components:
  - a great enhancement for the performance;
  - problematic error handling, because the exception does not show the real problem.
- Use a cursor in input components:
  - can greatly enhance the performance and avoid memory problems;
  - some database drivers load the whole result into memory if no cursor size is set, e.g. the MySQL driver.
- Set up the schema correctly, even if the settings are actually not necessary. This prevents warnings that hide really important problems.

Solution for the error handling in batch mode: a `BatchUpdateException` only shows that something went wrong; the actual problem is returned by `getNextException()`. Add a `tJavaFlex` in the flow right after the database output component (in its forwarded flow):

![tJavaFlex "catch BatchExceptions" after a database output](design_batch_exception_catch.png)

Begin:

```java
try {
```

Main: keep it empty.

End:

```java
} catch (java.sql.SQLException sqle) {
    java.sql.SQLException sqleNext = sqle.getNextException();
    if (sqleNext != null) {
        throw sqleNext;
    } else {
        throw sqle;
    }
}
```

### Job design

- Jumping from the wrong component and using return values:
  - always use `OnSubjobOk` if you need the return values of a component or want to be sure the work is done.
- `tFlowToIterate`:
  - a great tool to trigger subjobs;
  - the variable keys are `<row-name>.<column-name>`. Be aware: if you rename a flow, the variables already used are not always renamed accordingly.
- Deactivating a referenced component (like `tOracleConnection`) lets the referencing components choose another active one. If you activate the connection again, all other components stick with their new choice.
- Do not build huge main jobs by chaining a lot of jobs. All jobs use the same JVM and the same resources. Better consider execution plans in the TAC.
- `tMap` lookups:
  - decide whether the lookup is loaded once or per main row;
  - only load the columns you need for the join; this helps to avoid memory overruns.
- Load data used several times into a local storage (`tHashOutput`).
- Do not keep a cursor open for a long time. Better read the data into a `tHashOutput` and iterate over it from a `tHashInput`:

![Read requests into tHashOutput, then iterate over tHashInput with tFlowToIterate](design_hash_iterate.png)

### Miscellaneous

- Errors in an `If` trigger condition are shown at the component where the trigger starts.
- Errors in components of child jobs are sometimes shown in the main job if it contains a component with the same unique name.
- Problems in the `tPrejob` part do not prevent the main part of the job from running.
  - If the main part depends on the success of the pre part, use an `OnComponentOk` trigger to start it.
- After a failure in the main part, the error state can be reset in the `tPostjob` part.
  - Always use `tDie` as reaction to all kinds of errors: the `tDie` code survives.
- Spelling mistakes: correct them immediately. Otherwise you run into trouble later, because you forget the root cause.
- Take care of static resources:
  - reset sequences if you use them in a job that is called several times;
  - take care of the content of the `globalMap` if you run a subjob only under certain conditions and later code depends on values written by that subjob.

## 7. Release management

- Use the Talend version numbering.
  - Jobs can survive without it.
  - Services **must** use it, because Nexus does not overwrite an existing artifact with the same version.
  - Use the major number for functional changes due to changed requirements or incompatibility.
  - Use the minor number for bug fixes and compatible small improvements.
- Use commit messages: in the TAC a project can be set up to require a commit comment when a job or route is saved and unlocked (that means committed).
- Restrict the number of developers working on the production system. It should only be used by quality assurance, testers or administrators.

## 8. Deployment / external resources

General architecture:

![Talend Studio, SVN, Nexus, Talend CommandLine, TAC, Karaf and JobServer](design_deployment_architecture.png)

Separate environments for development/test and production:

![Develop/Test and Production environments sharing SVN and Nexus](design_deployment_test_production.png)

Process:

- Develop the jobs in the trunk.
- For tests, move the job into the test branch and deploy it to the snapshot repository in Nexus.
  - Nexus (and Maven) are configured not to overwrite existing artifact versions.
- For production, move the job into the production branch and deploy it to the release repository in Nexus.
- Hint: the original items of a job are part of the deployed job archive (folder `items`). This can be the last chance if everything else went wrong.
- Use the implicit context load to provide the credentials to the jobs. Never store production credentials in SVN or Git.

## 9. Documentation

Essential documentation:

- JIRA (or another tracker) for the development progress.
- Operative documentation:
  - is the job restartable,
  - necessary preconditions,
  - who is responsible for the development,
  - what is the necessary reaction if something went wrong.
- Development documentation:
  - which sources are read,
  - which targets are written,
  - who is the caller,
  - which jobs are called by this job,
  - necessary input values,
  - provided output values.

### Data flow diagrams with yEd

Show input files, jobs, tables and views (within their schemas). Draw the data flow as black arrow and the caller relation ("Start Job") as red dotted arrow.

Example 1: load from Excel files through the layers `dwh_load`, `dwh_core` and `dwh_mart` into a report:

![Data flow example 1](design_dataflow_example1.png)

Example 2: Google Analytics reporting with configuration, API processing and mart processing:

![Data flow example 2](design_dataflow_example2.png)

Example 3: data sources, ODS and mart schemas, Essbase cubes and an export:

![Data flow example 3](design_dataflow_example3.png)

Example 4: end-to-end monitoring with file loads, ODS, mart and Oracle BI:

![Data flow example 4](design_dataflow_example4.png)

### Tools to build documentation

- Confluence: *gliffy* is a good graphic editor, embedded in Confluence and also available standalone.
- yEd, a free graph editor (<https://www.yworks.com/products/yed>):
  - uses a graph XML format that can be checked semantically, because the network is not only a graphic;
  - cimt provides predefined graphical nodes for Talend.
- Talend Business Model:
  - has links to the actual jobs;
  - is a proprietary format.
