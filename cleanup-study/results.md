# Issue #2297 comparison

I compared the current behaviour at `16a6846c468baaf80e0571c4e355709b83878ce4` with A, B and C on the virtual-thread and StructuredTaskScope engines. Each engine ran each of the 24 rows 50 times per mode. All 9,600 trials finished within the three-second guard and reached their setup latches. Rows 15 to 24 used a 100 ms `VTask.timeout`.

Both engines gave the same outcomes except which concurrent release was primary in row 4. All 300 runs of row 4 with release reporting carried both failures exactly once. A bracketed list after an exception gives its suppressed failures. The ordered and unordered source-release probes in rows 16 and 17 wait for both tasks to start after the source has handed over its tail.

The full `:hkj-core:test` passed in all four modes on the default engine. JMH 1.37 used Temurin 25.0.5.1 on Windows with an Intel Core Ultra 7 255H. Each benchmark used `streamSize=1000`, one benchmark thread and two forks with three one-second warmups and five one-second measurements per fork. Four CPU samples before JMH ranged from 3.1% to 6.5%. The allocation table gives the mean and JMH-reported error for `gc.alloc.rate.norm`. See the [reproduction commands](README.md) and [probe counts](observations.csv).

## Recommendation

I recommend **C**, with releases reported on either kind of stop. A still loses rollback failures on a failed run. B turns the successful `take(1)` in rows 5 to 8 into a failure, including `ClosedByInterruptException` in the channel probes. C preserves all four results and carries the rollback errors on the original failure in rows 12, 13 and 19 to 23. That follows the successful-result rule agreed for Par and Scope in [#1945](https://github.com/higher-kinded-j/higher-kinded-j/issues/1945#issuecomment-8154471390).

The experiment distinguishes a close after failure at `Closing.runAfterFailure`, before cleanup clears the interrupt status. The run's report passes the reason to its dedicated closer along with a snapshot of the recorded failures. Before the inner merge has emitted, its interrupted first pull transfers the cleanup reports to the stopped parent, keeping releases and worker failures separate. After it has emitted, the parent's closer passes the failure reason when closing the inner tail. In both cases the timeout carries the inner rollback.

In row 24 the earlier task failure belongs to a batch that the caller never receives. C reports it as a suppressed task failure on the timeout. The probe records it separately from a rollback.

The experiment uses shared reporting code across the policies. C's mean for the unordered mapper was about 47,800 B/op above the base. The merge allocation intervals for C and the base overlap.

## Probe outcomes

| Row | Probe | Main | A | B | C |
| ---: | --- | --- | --- | --- | --- |
| 1 | Take from one stream with a failed release | release A | release A | release A | release A |
| 2 | Take from an ordered map with a failed source release | release A | release A | release A | release A |
| 3 | Take from an unordered map with a failed source release | release A | release A | release A | release A |
| 4 | Take from a merge with two failed releases | value [1] | Virtual 25/50 release A + [release B]<br>25/50 release B + [release A]<br>Structured 20/50 release A + [release B]<br>30/50 release B + [release A] | Virtual 27/50 release A + [release B]<br>23/50 release B + [release A]<br>Structured 31/50 release A + [release B]<br>19/50 release B + [release A] | Virtual 27/50 release A + [release B]<br>23/50 release B + [release A]<br>Structured 31/50 release A + [release B]<br>19/50 release B + [release A] |
| 5 | Take from a merge with a failed rollback | value [1] | value [1] | rollback A | value [1] |
| 6 | Take from an unordered map with a failed rollback | value [1] | value [1] | rollback A | value [1] |
| 7 | Take from a merge with a blocked channel | value [1] | value [1] | channel closed by interrupt | value [1] |
| 8 | Take from an unordered map with a blocked channel | value [1] | value [1] | channel closed by interrupt | value [1] |
| 9 | Failed zip and a failed release | primary + [release A] | primary + [release A] | primary + [release A] | primary + [release A] |
| 10 | Failed unordered function and a failed release | primary + [release A] | primary + [release A] | primary + [release A] | primary + [release A] |
| 11 | Failed merge source and a failed sibling release | primary | primary + [release A] | primary + [release A] | primary + [release A] |
| 12 | Failed merge source and a failed sibling rollback | primary | primary | primary + [rollback A] | primary + [rollback A] |
| 13 | Failed unordered function and a failed rollback | primary | primary | primary + [rollback A] | primary + [rollback A] |
| 14 | Failed merge source and a sibling cancellation echo | primary | primary | primary | primary |
| 15 | Timeout of a map task with a failed rollback | timeout + [rollback A] | timeout + [rollback A] | timeout + [rollback A] | timeout + [rollback A] |
| 16 | Timeout of an ordered map with a failed source release | timeout + [release A] | timeout + [release A] | timeout + [release A] | timeout + [release A] |
| 17 | Timeout of an unordered map with a failed source release | timeout + [release A] | timeout + [release A] | timeout + [release A] | timeout + [release A] |
| 18 | Timeout of a merge with two failed releases | timeout | timeout + [release A, release B] | timeout + [release A, release B] | timeout + [release A, release B] |
| 19 | Timeout of a merge with two failed rollbacks | timeout | timeout | timeout + [rollback A, rollback B] | timeout + [rollback A, rollback B] |
| 20 | Timeout of an ordered map with two failed rollbacks | timeout | timeout | timeout + [rollback A, rollback B] | timeout + [rollback A, rollback B] |
| 21 | Timeout of an unordered map with two failed rollbacks | timeout | timeout | timeout + [rollback A, rollback B] | timeout + [rollback A, rollback B] |
| 22 | Timeout before the inner merge emits | timeout | timeout | timeout + [rollback A] | timeout + [rollback A] |
| 23 | Timeout after the inner merge emits | timeout | timeout | timeout + [rollback A] | timeout + [rollback A] |
| 24 | Timed-out ordered batch with an earlier failed task | timeout | timeout | timeout + [earlier task] | timeout + [earlier task] |

## Existing core tests

| Mode | Full core test |
| --- | --- |
| main | Passed |
| A | Passed |
| B | Passed |
| C | Passed |

## Allocation

| Benchmark | Main B/op | A B/op | B B/op | C B/op |
| --- | ---: | ---: | ---: | ---: |
| `mergeTwoExecution` | 437,038 ± 625 | 452,794 ± 26,104 | 436,674 ± 884 | 452,683 ± 26,197 |
| `parEvalMapUnorderedConcurrency4` | 681,193 ± 914 | 741,232 ± 7,928 | 732,959 ± 19,873 | 728,995 ± 13,047 |
