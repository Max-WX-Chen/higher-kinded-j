// Copyright (c) 2025 - 2026 Magnus Smith
// Licensed under the MIT License. See LICENSE.md in the project root for license information.
package org.higherkindedj.hkt.vstream;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.concurrent.locks.LockSupport;
import java.util.function.IntPredicate;
import org.higherkindedj.hkt.vtask.VTask;
import org.jspecify.annotations.Nullable;

/** Executable measurement harness for the eight probes in #2100. */
public final class MergeStudyProbes {
  private static final int[] LIMITS = {1, 2, 16};
  private static final int REPEATS = 3;
  private static final long DEADLINE_SECONDS = 4;

  public static void main(String[] args) throws InterruptedException {
    System.out.println("PROBE,strategy,limit,trial,probe,status,detail");
    for (int trial = 1; trial <= REPEATS; trial++) {
      compare(new Candidate(null, 0), trial);
      for (MergeStudy.Strategy strategy : MergeStudy.Strategy.values()) {
        for (int limit : LIMITS) {
          compare(new Candidate(strategy, limit), trial);
        }
      }
    }
  }

  private static void compare(Candidate candidate, int trial) throws InterruptedException {
    measure(candidate, trial, "1.2", () -> heldWhilePaused(candidate, 2));
    measure(candidate, trial, "1.8", () -> heldWhilePaused(candidate, 8));
    measure(candidate, trial, "2", () -> finiteOrder(candidate));
    measure(candidate, trial, "3", () -> completionAfterPause(candidate));
    measure(candidate, trial, "4", () -> failureAfterPause(candidate));
    measure(candidate, trial, "5", () -> closeWhileFull(candidate));
    measure(candidate, trial, "6.1", () -> alongsideIdleSources(candidate, 1));
    measure(candidate, trial, "6.4", () -> alongsideIdleSources(candidate, 4));
    measure(candidate, trial, "7", () -> sourceInterrupts(candidate));
    measure(candidate, trial, "8", () -> replayHeldTail(candidate));
    measure(candidate, trial, "F", () -> slowArrival(candidate));
  }

  @FunctionalInterface
  private interface Probe {
    String measure() throws Throwable;
  }

  private record Outcome(String status, String detail) {}

  private static void measure(Candidate candidate, int trial, String name, Probe probe)
      throws InterruptedException {
    CompletableFuture<Outcome> result = new CompletableFuture<>();
    Thread runner =
        Thread.ofVirtual()
            .start(
                () -> {
                  try {
                    result.complete(new Outcome("OK", probe.measure()));
                  } catch (Throwable t) {
                    result.complete(new Outcome("FAIL", t.toString()));
                  }
                });
    Outcome outcome;
    try {
      outcome = result.get(DEADLINE_SECONDS, TimeUnit.SECONDS);
    } catch (TimeoutException expired) {
      runner.interrupt();
      runner.join(1000);
      outcome = new Outcome("TIMEOUT", DEADLINE_SECONDS + "s; cancelled=" + !runner.isAlive());
    } catch (java.util.concurrent.ExecutionException failed) {
      throw new AssertionError(failed);
    }
    System.out.printf(
        "PROBE,%s,%d,%d,%s,%s,%s%n",
        candidate.name(),
        candidate.limit(),
        trial,
        name,
        outcome.status(),
        outcome.detail().replace(',', ';').replace('\n', ' ').replace('\r', ' '));
  }

  private record Candidate(MergeStudy.@Nullable Strategy strategy, int limit) {
    String name() {
      return strategy == null ? "BASELINE" : strategy.name();
    }

    <A> VStream<A> merge(List<VStream<A>> sources) {
      return merge(sources, null);
    }

    <A> VStream<A> merge(List<VStream<A>> sources, MergeStudy.@Nullable SourceStart sourceStart) {
      return strategy == null
          ? VStreamPar.merge(sources)
          : MergeStudy.merge(sources, strategy, limit, sourceStart);
    }
  }

  private record Element(int source, int index) {}

  private static final class Sources {
    private final AtomicIntegerArray read;
    private final AtomicReferenceArray<@Nullable Thread> threads;

    Sources(int count) {
      read = new AtomicIntegerArray(count);
      threads = new AtomicReferenceArray<>(count);
    }

    void onStart(int source) {
      threads.compareAndSet(source, null, Thread.currentThread());
    }

    VStream<Element> finite(int source, int length) {
      return elements(source, 0, length, VStream.empty());
    }

    VStream<Element> elements(int source, int index, int length, VStream<Element> end) {
      return () ->
          () -> {
            onStart(source);
            if (index == length) {
              return end.pull().execute();
            }
            read.incrementAndGet(source);
            return new VStream.Step.Emit<>(
                new Element(source, index), elements(source, index + 1, length, end));
          };
    }

    int[] reads() {
      int[] snapshot = new int[read.length()];
      for (int i = 0; i < snapshot.length; i++) {
        snapshot[i] = read.get(i);
      }
      return snapshot;
    }

    int[] awaitPaused() throws InterruptedException {
      return awaitPaused(ignored -> false);
    }

    int[] awaitPaused(IntPredicate heldByProbe) throws InterruptedException {
      while (true) {
        int[] counts = reads();
        if (quiescent(heldByProbe) && Arrays.equals(counts, reads()) && quiescent(heldByProbe)) {
          return counts;
        }
        if (Thread.interrupted()) {
          throw new InterruptedException();
        }
        LockSupport.parkNanos(100_000);
      }
    }

    private boolean quiescent(IntPredicate heldByProbe) {
      for (int i = 0; i < threads.length(); i++) {
        Thread thread = threads.get(i);
        if (thread == null) {
          return false;
        }
        if (thread.getState() == Thread.State.TERMINATED || heldByProbe.test(i)) {
          continue;
        }
        if (thread.getState() != Thread.State.WAITING
            || !Arrays.stream(thread.getStackTrace()).anyMatch(Sources::isWaitingForCapacity)) {
          return false;
        }
      }
      return true;
    }

    private static boolean isWaitingForCapacity(StackTraceElement frame) {
      return (frame.getClassName().equals("java.util.concurrent.Semaphore")
              && frame.getMethodName().equals("acquire"))
          || (frame.getClassName().equals(MergeStudy.class.getName() + "$QueueBuffer")
              && frame.getMethodName().equals("awaitRoom"));
    }
  }

  private static String heldWhilePaused(Candidate candidate, int count) throws Throwable {
    Sources inputs = new Sources(count);
    List<VStream<Element>> sources = new ArrayList<>();
    for (int source = 0; source < count; source++) {
      sources.add(inputs.finite(source, 20_000));
    }
    var first = emit(candidate.merge(sources, inputs::onStart));
    try {
      int[] held = inputs.awaitPaused();
      held[first.value().source()]--;
      return "held="
          + Arrays.stream(held).sum()
          + ";largestSource="
          + Arrays.stream(held).max().orElseThrow()
          + ";perSource="
          + Arrays.toString(held);
    } finally {
      first.tail().close().execute();
    }
  }

  private static String finiteOrder(Candidate candidate) throws Throwable {
    Sources inputs = new Sources(3);
    List<Element> values =
        candidate
            .merge(List.of(inputs.finite(0, 7), inputs.finite(1, 11), inputs.finite(2, 13)))
            .toList()
            .execute();
    verifyOrder(values, 7, 11, 13);
    return "31 elements in per-source order";
  }

  private static String completionAfterPause(Candidate candidate) throws Throwable {
    Sources inputs = new Sources(2);
    var first =
        emit(candidate.merge(List.of(inputs.finite(0, 3), inputs.finite(1, 3)), inputs::onStart));
    try {
      inputs.awaitPaused();
      List<Element> values = new ArrayList<>();
      values.add(first.value());
      values.addAll(first.tail().toList().execute());
      verifyOrder(values, 3, 3);
      return "six elements and completion";
    } finally {
      first.tail().close().execute();
    }
  }

  private static String failureAfterPause(Candidate candidate) throws Throwable {
    Sources inputs = new Sources(2);
    CountDownLatch atFailure = new CountDownLatch(1);
    CountDownLatch fail = new CountDownLatch(1);
    var expected = new IllegalStateException("probe failure");
    VStream<Element> failure =
        () ->
            () -> {
              atFailure.countDown();
              fail.await();
              throw expected;
            };
    var first =
        emit(
            candidate.merge(
                List.of(inputs.finite(0, 20_000), inputs.elements(1, 0, 2, failure)),
                inputs::onStart));
    try {
      inputs.awaitPaused(index -> index == 1 && atFailure.getCount() == 0);
      fail.countDown();
      try {
        List<Element> values = first.tail().toList().execute();
        throw new AssertionError("Failure was lost after " + values.size() + " elements");
      } catch (IllegalStateException actual) {
        check(actual == expected, "The original failure must arrive");
      }
      return "original failure arrived";
    } finally {
      fail.countDown();
      first.tail().close().execute();
    }
  }

  private static String closeWhileFull(Candidate candidate) throws Throwable {
    Sources inputs = new Sources(4);
    AtomicIntegerArray finalised = new AtomicIntegerArray(4);
    CountDownLatch eachStarted = new CountDownLatch(4);
    List<VStream<Element>> sources = new ArrayList<>();
    for (int source = 0; source < 4; source++) {
      int index = source;
      sources.add(
          VStream.<Element>defer(
                  () -> {
                    eachStarted.countDown();
                    return inputs.finite(index, Integer.MAX_VALUE);
                  })
              .onFinalize(VTask.exec(() -> finalised.incrementAndGet(index))));
    }
    var first = emit(candidate.merge(sources, inputs::onStart));
    try {
      if (candidate.strategy() == null) {
        // Today's merge has no full state. Close after all four endless sources start.
        eachStarted.await();
      } else {
        inputs.awaitPaused();
      }
    } finally {
      first.tail().close().execute();
    }
    for (int i = 0; i < finalised.length(); i++) {
      check(finalised.get(i) == 1, "Each source finaliser must run once");
    }
    check(
        Executing.pulled(first.tail()) instanceof VStream.Step.Done<?>, "The closed tail must end");
    return "four finalisers and closed tail";
  }

  private static String alongsideIdleSources(Candidate candidate, int idleCount) throws Throwable {
    CountDownLatch idleEntered =
        new CountDownLatch(
            candidate.strategy() == null ? idleCount : Math.min(idleCount, candidate.limit()));
    CountDownLatch releaseIdle = new CountDownLatch(1);
    VStream<Element> idle =
        () ->
            () -> {
              idleEntered.countDown();
              releaseIdle.await();
              return new VStream.Step.Done<>();
            };
    List<VStream<Element>> sources = new ArrayList<>();
    for (int i = 0; i < idleCount; i++) {
      sources.add(idle);
    }
    Sources inputs = new Sources(1);
    VStream<Element> fast = inputs.finite(0, 50);
    // Make quiet pulls enter before the useful producer competes for capacity.
    sources.add(
        candidate.strategy() == null
            ? () ->
                () -> {
                  idleEntered.await();
                  return fast.pull().execute();
                }
            : fast);
    VStream<Element> tail =
        candidate.merge(
            sources,
            index -> {
              if (index == idleCount) {
                idleEntered.await();
              }
            });
    try {
      for (int index = 0; index < 50; index++) {
        var next = emit(tail);
        check(next.value().index() == index, "The finite source must arrive in order");
        tail = next.tail();
      }
      return "all 50 elements";
    } finally {
      try {
        tail.close().execute();
      } finally {
        releaseIdle.countDown();
      }
    }
  }

  private static String sourceInterrupts(Candidate candidate) throws Throwable {
    VStream<Integer> endsInterrupted =
        () ->
            () -> {
              Thread.currentThread().interrupt();
              return new VStream.Step.Done<>();
            };
    List<Integer> values =
        candidate.merge(List.of(endsInterrupted, VStream.of(2))).toList().execute();
    check(values.equals(List.of(2)), "A source's interrupted end must arrive");

    var ownInterrupt = new InterruptedException("probe source interrupt");
    VStream<Integer> interrupted =
        () ->
            () -> {
              throw ownInterrupt;
            };
    try {
      List<Integer> failed =
          candidate.merge(List.of(interrupted, VStream.of(2))).toList().execute();
      throw new AssertionError("Source interruption was lost after " + failed.size() + " elements");
    } catch (InterruptedException actual) {
      check(actual == ownInterrupt, "The original source interrupt must arrive");
      return "end and original source interruption; terminalInterrupt=" + Thread.interrupted();
    }
  }

  private static String slowArrival(Candidate candidate) throws Throwable {
    Sources inputs = new Sources(2);
    CountDownLatch slowWaiting = new CountDownLatch(1);
    CountDownLatch allowSlow = new CountDownLatch(1);
    VStream<Element> fast = inputs.finite(0, 20_000);
    VStream<Element> slow = inputs.finite(1, 1);
    VStream<Element> delayed =
        () ->
            () -> {
              inputs.onStart(1);
              slowWaiting.countDown();
              allowSlow.await();
              return slow.pull().execute();
            };
    var stream =
        candidate.merge(
            List.of(fast, candidate.strategy() == null ? delayed : slow),
            index -> {
              inputs.onStart(index);
              if (index == 1) {
                slowWaiting.countDown();
                allowSlow.await();
              }
            });
    var first = emit(stream);
    check(first.value().source() == 0, "The fast producer must read first");
    VStream<Element> tail = first.tail();
    try {
      slowWaiting.await();
      inputs.awaitPaused(index -> index == 1);
      allowSlow.countDown();
      int slowReadWhilePaused = inputs.awaitPaused()[1];
      int fastBeforeSlow = 0;
      while (true) {
        var next = emit(tail);
        tail = next.tail();
        if (next.value().source() == 1) {
          return "slowReadWhilePaused=" + slowReadWhilePaused + ";fastBeforeSlow=" + fastBeforeSlow;
        }
        fastBeforeSlow++;
      }
    } finally {
      try {
        tail.close().execute();
      } finally {
        allowSlow.countDown();
      }
    }
  }

  private static String replayHeldTail(Candidate candidate) throws Throwable {
    Sources inputs = new Sources(2);
    var first =
        emit(
            candidate.merge(
                List.of(inputs.finite(0, 200), inputs.finite(1, 200)), inputs::onStart));
    VStream<Element> held = first.tail();
    try {
      VStream.Step<Element> step = Executing.pulled(held);
      int[] before = inputs.awaitPaused();
      for (int replay = 0; replay < 50; replay++) {
        check(Executing.pulled(held) == step, "A held tail must replay the same step");
      }
      check(Arrays.equals(before, inputs.awaitPaused()), "Replaying a tail must not read ahead");
      return "same step 50 times and zero additional reads";
    } finally {
      held.close().execute();
    }
  }

  private static <A> VStream.Step.Emit<A> emit(VStream<A> stream) throws Throwable {
    var next = stream;
    while (true) {
      switch (Executing.pulled(next)) {
        case VStream.Step.Emit<A> emit -> {
          return emit;
        }
        case VStream.Step.Skip<A> skip -> next = skip.tail();
        case VStream.Step.Fail<A> fail -> throw fail.error();
        case VStream.Step.Done<A> ignored -> throw new AssertionError("Expected another element");
      }
    }
  }

  private static void verifyOrder(List<Element> observed, int... expected) {
    int[] next = new int[expected.length];
    for (Element element : observed) {
      check(element.index() == next[element.source()]++, "Source order must be preserved");
    }
    check(Arrays.equals(next, expected), "Every element must arrive exactly once");
  }

  private static void check(boolean condition, String message) {
    if (!condition) {
      throw new AssertionError(message);
    }
  }
}
