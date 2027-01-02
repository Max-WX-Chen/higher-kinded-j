// Copyright (c) 2025 - 2026 Magnus Smith
// Licensed under the MIT License. See LICENSE.md in the project root for license information.
package org.higherkindedj.hkt.vstream;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import org.higherkindedj.hkt.util.Cleanup;
import org.higherkindedj.hkt.vtask.VTask;
import org.higherkindedj.hkt.vtask.VTaskExecutionException;
import org.jspecify.annotations.Nullable;

/** Selects a cleanup policy in the issue #2297 experiment. */
final class CleanupStudy {
  private enum Policy {
    A,
    B,
    C
  }

  private static final Policy POLICY =
      Policy.valueOf(System.getProperty("hkj.study.cleanup.mode", "A"));
  static final boolean RECORD_WORKERS = POLICY != Policy.A;
  private static final ScopedValue<Throwable> FAILED_CLOSE = ScopedValue.newInstance();
  private static final ScopedValue<Report> READING = ScopedValue.newInstance();

  private CleanupStudy() {}

  static <T, X extends Throwable> T reading(Report report, ScopedValue.CallableOp<T, X> work)
      throws X {
    return ScopedValue.where(READING, report).call(work);
  }

  static void runReading(Report report, Runnable work) {
    ScopedValue.where(READING, report).run(work);
  }

  static <A> A carrying(@Nullable Throwable failure, VTask<A> cleanup) throws Throwable {
    if (failure == null) {
      return Executing.executed(cleanup);
    }
    return ScopedValue.where(FAILED_CLOSE, failure).call(() -> Executing.executed(cleanup));
  }

  static void afterFailure(Throwable failure, VTask<?> cleanup) {
    Cleanup.afterFailure(failure, () -> carrying(failure, cleanup));
  }

  private static @Nullable Throwable closeCause() {
    return FAILED_CLOSE.isBound() ? FAILED_CLOSE.get() : null;
  }

  static void suppressWorker(Throwable primary, Throwable worker) {
    recordedProblems(worker, problem -> Cleanup.suppress(primary, problem));
  }

  private static void recordedProblems(Throwable failure, Consumer<Throwable> record) {
    if (!Executing.isInterrupt(failure)) {
      record.accept(failure);
      return;
    }
    Throwable echo = failure;
    while (echo instanceof VTaskExecutionException wrapper) {
      for (Throwable carried : wrapper.getSuppressed()) {
        record.accept(carried);
      }
      echo = Objects.requireNonNull(wrapper.getCause());
    }
    for (Throwable carried : echo.getSuppressed()) {
      record.accept(carried);
    }
  }

  /** Keeps release failures separate from the outcomes of stopped workers. */
  static final class Report {
    private final BooleanSupplier stopped;
    private volatile @Nullable Throwable reason;
    private @Nullable Throwable releaseFailure;
    private @Nullable List<Throwable> workerFailures;

    Report(BooleanSupplier stopped) {
      this.stopped = stopped;
    }

    void stoppingFor(Throwable failure) {
      reason = failure;
    }

    void noteClose() {
      Throwable cause = closeCause();
      if (cause != null) {
        stoppingFor(cause);
      }
    }

    @Nullable Throwable reason() {
      return reason;
    }

    synchronized void release(Throwable failure) {
      releaseFailure = Cleanup.keep(releaseFailure, failure);
    }

    void worker(Throwable failure) {
      if (Executing.isInterrupt(failure)) {
        // The echo itself is discarded. A release already attached by the stream is still due.
        recordedProblems(failure, this::release);
      } else if (RECORD_WORKERS) {
        record(failure);
      }
    }

    private synchronized void record(Throwable failure) {
      if (workerFailures == null) {
        workerFailures = new ArrayList<>();
      }
      workerFailures.add(failure);
    }

    void suppressWorkers(Throwable failure) {
      for (Throwable worker : takeWorkers()) {
        Cleanup.suppress(failure, worker);
      }
    }

    synchronized void suppressRelease(Throwable failure) {
      if (releaseFailure != null) {
        Cleanup.suppress(failure, releaseFailure);
      }
    }

    /**
     * The first reporting close takes each failure. A stopped parent takes both kinds separately.
     */
    void finishClose() throws Throwable {
      Throwable cause = closeCause();
      Report parent = READING.isBound() ? READING.get() : null;
      Snapshot snapshot = take();
      Throwable release = snapshot.release();
      if (cause != null
          && Executing.isInterrupt(cause)
          && parent != null
          && parent != this
          && parent.stopped.getAsBoolean()) {
        if (release != null) {
          parent.release(release);
        }
        for (Throwable worker : snapshot.workers()) {
          parent.record(worker);
        }
        return;
      }
      for (Throwable worker : snapshot.workers()) {
        if (cause != null) {
          Cleanup.suppress(cause, worker);
        } else if (POLICY == Policy.B) {
          release = Cleanup.keep(release, worker);
        }
      }
      if (release != null) {
        throw release;
      }
    }

    private synchronized Snapshot take() {
      Snapshot snapshot = new Snapshot(releaseFailure, takeWorkers());
      releaseFailure = null;
      return snapshot;
    }

    private synchronized List<Throwable> takeWorkers() {
      List<Throwable> failures = workerFailures;
      workerFailures = null;
      return failures == null ? List.of() : failures;
    }

    private record Snapshot(@Nullable Throwable release, List<Throwable> workers) {}
  }
}
