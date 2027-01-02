# VStream cleanup comparison for #2297

The base is `16a6846c468baaf80e0571c4e355709b83878ce4`. The three experimental policies share the release and cancellation bookkeeping. Policy A drops stopped-worker failures. Policy B reports them even after a successful stop. Policy C attaches them to a failed run. All three preserve release failures and the details carried by a cancellation echo.

## Probes and existing tests

Use JDK 25. `VStreamCleanupStudy` runs each of the issue's 24 shapes 50 times, with a three-second limit per attempt. Latches coordinate the producers and tasks. The timeout scenarios use a 100 ms `VTask.timeout` and check that the participants have started.

```sh
./gradlew -I cleanup-study/cleanup-study.init.gradle \
  -PcleanupStudyProbe="$PWD/cleanup-study/probes" -PcleanupStudyMode=C \
  :hkj-core:test --tests '*VStreamCleanupStudy*' -x :hkj-core:jacocoTestReport
```

Use `-PscopeEngine=structured` to select the StructuredTaskScope engine. Set `cleanupStudyMode` to `A`, `B` or `C`. For a clean baseline checkout at the commit above, use the same init script and probe directory by absolute path, with `cleanupStudyMode=main`.

Run the existing tests for each policy without the probe source directory.

```sh
./gradlew -I cleanup-study/cleanup-study.init.gradle \
  -PcleanupStudyMode=C :hkj-core:test -x :hkj-core:jacocoTestReport
```

## Allocation

Build `:hkj-benchmarks:jmhJar` once on the base and once with the experiment. Run the following with the default scope engine. Change the mode to `A`, `B` or `C` for the experiment JAR. Use `main` with the base JAR.

```sh
java -cp hkj-benchmarks/build/libs/hkj-benchmarks-0.7.0-SNAPSHOT-jmh.jar \
  org.openjdk.jmh.Main '.*VStreamBenchmark\.(mergeTwoExecution|parEvalMapUnorderedConcurrency4)$' \
  -prof gc -bm avgt -tu ns -p streamSize=1000 -t 1 -f 2 -wi 3 -w 1s -i 5 -r 1s -to 15s \
  -jvmArgs '-Xms512m -Xmx512m -Dhkj.study.cleanup.mode=C' -foe true
```

The tables report `gc.alloc.rate.norm` in bytes per benchmark invocation. [Results](results.md) and [probe counts](observations.csv).
