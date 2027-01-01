# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

Talend components tJobInstance* for the cimt batch job framework (job instance logging, live check, data range scanning).
User-facing behaviour and parameters are described in `README.md` (overview, tables, database setup) and the Markdown manuals in `doc/` (`<ComponentName>.md` per component, `talend_job_design_topics.md` for job design best practices). Keep them in step when parameters change.

## Build

```bash
mvn clean install                      # test, assemble component(s), copy them to ${custom_component_folder}
mvn test -Dtest=SomeTest#someMethod   # single test class or method
```

The database tests need the PostgreSQL container `talendcomp_tJobInstance` (database `monitor` on `localhost:5433`, postgres/postgres, schema `dwh_manage` from `src/main/resources/create_table_pgsql.sql`):

```bash
docker compose -f docker/docker-compose.yml up -d --wait
```

Without the database these tests are skipped. Other settings: `-Dmonitor.url/user/password` or `MONITOR_URL/USER/PASSWORD`. All test data uses job names `junit_*` and is removed by the tests.

Java 17 (`release` in the compiler plugin; needs Talend 8 or Talaxie); `cimt-talendcomp-maven-plugin` 5.2.1: the components are assembled in the phase `install`, `mvn package` only builds the jar. `custom_component_folder` is defined in `~/.m2/settings.xml`.

## Structure

- `src/main/java` (`de.cimt.talendcomp.jobinstance`): the runtime library. Generated job code calls these classes by fully qualified name.
- `src/main/components/<Name>/`: `<Name>_java.xml` (descriptor), `*.javajet` (code-generation templates), `<Name>_messages.properties` (labels, `LONG_NAME` required) and the icon. A parameter change usually touches all three plus the library.
- Components: tJobInstanceStart, tJobInstanceEnd, tJobInstanceLiveCheck, tJobDataRangeScanner. Each has its own plugin `<execution>` in `pom.xml`.
  Only tJobInstanceStart, tJobInstanceLiveCheck bundle the jars; the others set `noJars` and need a jar-bundling component in the same job.
  tJobDataRangeScanner passes its rows on without code in its template: with `DATA_AUTO_PROPAGATE="true"` in the HEADER, Studio itself adds `out = in;` after the MAIN part (`component_part_footer.javajet` of `org.talend.designer.codegen`). mock-talend-javajet does not generate this part.
- Generated at `install`, do not hand-edit: the `<IMPORTS>` block, HEADER `VERSION`/`RELEASE_DATE` and the `RELEASE_LABEL_*` label in the advanced settings of `_java.xml` (not kept in the sources), and jars in the component folders. Bump the version in `pom.xml`.
