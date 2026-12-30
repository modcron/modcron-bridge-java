# Releasing

How a release of Modcron Bridge for Java is published.

## The command

```
mvn -B -Dpublish -DskipTests clean deploy
```

plus the release repository (`-DaltDeploymentRepository=...` or the releaser's settings). It must run online:
Maven refuses to deploy in offline mode (`-o`).

**`-Dpublish` is required.** It switches on the `publish` profile, which skips compiling the tests, and switches off
the `stand-in-jar` profile. Without it the stand-in Modcron's test jar (`modcron-bridge-<version>-tests.jar`) is
published too, and that jar is not a promised API.

## What it publishes

For each version:

- 4 poms: `modcron-bridge-parent`, `modcron-bridge-protocol`, `modcron-bridge`, `modcron-bridge-spring-boot-starter`;
- for each of the three modules, the jar, the `-sources` jar and the `-javadoc` jar (9 jars);
- no `-tests` jar.

Every jar carries `META-INF/LICENSE` and `META-INF/NOTICE`.

## Before releasing

- All four poms carry the release version: no SNAPSHOT, no version ranges.
- The release head has passed the whole suite (`mvn -B clean verify`, all modules, nothing skipped).
- The tests pass against the oldest supported versions too (Spring Boot 4.0.0, Jackson 3.0.0):
  `mvn clean test-compile` and then `mvn -Poldest-supported test`.
- And against the newest Jackson line, on the classes built with the default version:
  `mvn clean test-compile` and then `mvn -Dmaven.main.skip=true -Djackson.version=3.3.0 test`.
- A dry run to a folder lists exactly the files above:

  ```
  mvn -B -Dpublish -DskipTests clean deploy -DaltDeploymentRepository=local::file:///tmp/bridge-dry
  ```
