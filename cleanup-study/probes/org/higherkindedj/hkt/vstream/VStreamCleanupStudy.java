// Copyright (c) 2025 - 2026 Magnus Smith
// Licensed under the MIT License. See LICENSE.md in the project root for license information.
package org.higherkindedj.hkt.vstream;

import java.nio.ByteBuffer;
import java.nio.channels.ClosedByInterruptException;
import java.nio.channels.Pipe;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.higherkindedj.hkt.vtask.VTask;
import org.higherkindedj.hkt.vtask.VTaskExecutionException;
import org.higherkindedj.hkt.vtask.spi.ScopeEngine;
import org.junit.jupiter.api.Test;

class VStreamCleanupStudy {
  private static final Duration TIMEOUT = Duration.ofMillis(100);

  @Test
  void compareCleanupOutcomes() throws Exception {
    List<Shape> shapes =
        List.of(
            this::row01, this::row02, this::row03, this::row04, this::row05, this::row06,
            this::row07, this::row08, this::row09, this::row10, this::row11, this::row12,
            this::row13, this::row14, this::row15, this::row16, this::row17, this::row18,
            this::row19, this::row20, this::row21, this::row22, this::row23, this::row24);
    int trials = Integer.getInteger("hkj.study.cleanup.trials", 50);
    String engine = ScopeEngine.current().getClass().getSimpleName();
    String mode = System.getProperty("hkj.study.cleanup.mode", "main");
    try (var rows = Executors.newFixedThreadPool(4)) {
      List<Future<Map<String, Integer>>> all = new ArrayList<>(shapes.size());
      for (Shape shape : shapes) {
        all.add(rows.submit(() -> measure(shape, trials)));
      }
      for (int i = 0; i < all.size(); i++) {
        for (var result : all.get(i).get().entrySet()) {
          System.out.printf("CLEANUP_PROBE\t%s\t%s\t%d\t%d\t%s%n",
              mode, engine, i + 1, result.getValue(), result.getKey());
        }
      }
    }
  }

  private static Map<String, Integer> measure(Shape shape, int trials) throws Exception {
    Map<String, Integer> outcomes = new TreeMap<>();
    for (int i = 0; i < trials; i++) {
      var trial = new FutureTask<>(() -> {
        try {
          return shape.run();
        } catch (Throwable error) {
          return "FIXTURE " + describe(error);
        }
      });
      Thread worker = Thread.ofVirtual().start(trial);
      String observed;
      try {
        observed = trial.get(3, TimeUnit.SECONDS);
      } catch (TimeoutException timedOut) {
        trial.cancel(true);
        worker.join(250);
        observed = worker.isAlive() ? "HANG (worker still alive)" : "HANG (interrupted)";
      }
      outcomes.merge(observed, 1, Integer::sum);
    }
    return outcomes;
  }

  @FunctionalInterface
  private interface Shape {
    String run() throws Throwable;
  }

  private String row01() {
    return observe(badRelease(VStream.repeat(1), "A").take(1).toList());
  }

  private String row02() {
    var stream = VStreamPar.parEvalMap(badRelease(VStream.repeat(1), "A"), 2, VTask::succeed);
    return observe(stream.take(1).toList());
  }

  private String row03() {
    var stream =
        VStreamPar.parEvalMapUnordered(badRelease(VStream.repeat(1), "A"), 2, VTask::succeed);
    return observe(stream.take(1).toList());
  }

  private String row04() {
    var opened = new CountDownLatch(2);
    var first = badRelease(gatedOneThenWait(opened), "A");
    var second = badRelease(gatedOneThenWait(opened), "B");
    return withStarted(observe(VStreamPar.merge(first, second).take(1).toList()), opened);
  }

  private String row05() {
    var started = new CountDownLatch(1);
    return observe(VStreamPar.merge(firstAfter(started), pulling(rollingBack(started, "A")))
        .take(1).toList());
  }

  private String row06() {
    var started = new CountDownLatch(1);
    return observe(unorderedPair(after(started, VTask.succeed(1)), rollingBack(started, "A"))
        .take(1).toList());
  }

  private String row07() {
    var started = new CountDownLatch(1);
    return observe(VStreamPar.merge(firstAfter(started), pulling(channelRead(started)))
        .take(1).toList());
  }

  private String row08() {
    var started = new CountDownLatch(1);
    return observe(unorderedPair(after(started, VTask.succeed(1)), channelRead(started))
        .take(1).toList());
  }

  private String row09() {
    VStream<Integer> first = VStream.of(1).concat(pulling(VTask.fail(primary())));
    var second = badRelease(VStream.repeat(2), "A");
    return observe(first.zipWith(second, Integer::sum).toList());
  }

  private String row10() {
    VStream<Integer> mapped = VStreamPar.parEvalMapUnordered(
        badRelease(VStream.repeat(1), "A"), 2, _ -> { throw primary(); });
    return observe(mapped.toList());
  }

  private String row11() {
    var started = new CountDownLatch(1);
    var first = failAfter(started);
    var second = badRelease(pulling(waiting(started)), "A");
    return observe(VStreamPar.merge(first, second).toList());
  }

  private String row12() {
    var started = new CountDownLatch(1);
    return observe(VStreamPar.merge(failAfter(started), pulling(rollingBack(started, "A")))
        .toList());
  }

  private String row13() {
    var started = new CountDownLatch(1);
    var rolling = rollingBack(started, "A");
    var mapped = VStreamPar.parEvalMapUnordered(VStream.of(1, 2), 2, n -> {
      if (n == 1) {
        return rolling;
      }
      awaitInFunction(started);
      throw primary();
    });
    return observe(mapped.toList());
  }

  private String row14() {
    var started = new CountDownLatch(1);
    return observe(VStreamPar.merge(failAfter(started), pulling(waiting(started))).toList());
  }

  private String row15() {
    var started = new CountDownLatch(1);
    return timed(pulling(rollingBack(started, "A")), started);
  }

  private String row16() {
    var started = new CountDownLatch(2);
    return timed(VStreamPar.parEvalMap(
        badRelease(VStream.repeat(1), "A"), 2, _ -> waiting(started)), started);
  }

  private String row17() {
    var started = new CountDownLatch(2);
    return timed(VStreamPar.parEvalMapUnordered(
        badRelease(VStream.repeat(1), "A"), 2, _ -> waiting(started)), started);
  }

  private String row18() {
    var started = new CountDownLatch(2);
    var first = badRelease(pulling(waiting(started)), "A");
    var second = badRelease(pulling(waiting(started)), "B");
    return timed(VStreamPar.merge(first, second), started);
  }

  private String row19() {
    var started = new CountDownLatch(2);
    return timed(VStreamPar.merge(
        pulling(rollingBack(started, "A")), pulling(rollingBack(started, "B"))), started);
  }

  private String row20() {
    var started = new CountDownLatch(2);
    var first = rollingBack(started, "A");
    var second = rollingBack(started, "B");
    return timed(VStreamPar.parEvalMap(VStream.of(1, 2), 2, n -> n == 1 ? first : second), started);
  }

  private String row21() {
    var started = new CountDownLatch(2);
    return timed(unorderedPair(rollingBack(started, "A"), rollingBack(started, "B")), started);
  }

  private String row22() {
    var started = new CountDownLatch(3);
    var inner = VStreamPar.merge(pulling(rollingBack(started, "A")), pulling(waiting(started)));
    return timed(VStreamPar.merge(inner, pulling(waiting(started))), started);
  }

  private String row23() {
    var rollingStarted = new CountDownLatch(1);
    var outerStarted = new CountDownLatch(1);
    var firstSeen = new AtomicBoolean();
    var first = firstAfter(rollingStarted).concat(pulling(waiting(new CountDownLatch(0))));
    var inner = VStreamPar.merge(first, pulling(rollingBack(rollingStarted, "A")));
    var outer = VStreamPar.merge(inner, pulling(waiting(outerStarted))).peek(_ -> firstSeen.set(true));
    String outcome = withStarted(timed(outer, rollingStarted), outerStarted);
    return firstSeen.get() ? outcome : "SETUP first element missing; " + outcome;
  }

  private String row24() {
    var thrown = new CountDownLatch(1);
    var waitingStarted = new CountDownLatch(1);
    VTask<Integer> failOnce = () -> {
      thrown.countDown();
      throw new IllegalStateException("earlier task");
    };
    VTask<Integer> wait = after(thrown, waiting(waitingStarted));
    var ordered = VStreamPar.parEvalMap(VStream.of(1, 2), 2, n -> n == 1 ? failOnce : wait);
    return withStarted(timed(ordered, waitingStarted), thrown);
  }

  private static VStream<Integer> unorderedPair(VTask<Integer> first, VTask<Integer> second) {
    return VStreamPar.parEvalMapUnordered(VStream.of(1, 2), 2, n -> n == 1 ? first : second);
  }

  private static VStream<Integer> gatedOneThenWait(CountDownLatch ready) {
    VTask<Integer> first = () -> {
      ready.countDown();
      await(ready);
      return 1;
    };
    return pulling(first).concat(pulling(waiting(new CountDownLatch(0))));
  }

  private static VStream<Integer> firstAfter(CountDownLatch ready) {
    return pulling(after(ready, VTask.succeed(1)));
  }

  private static VStream<Integer> failAfter(CountDownLatch ready) {
    return pulling(after(ready, VTask.fail(primary())));
  }

  private static IllegalStateException primary() {
    return new IllegalStateException("primary");
  }

  private static VTask<Integer> after(CountDownLatch ready, VTask<Integer> task) {
    return () -> { await(ready); return task.execute(); };
  }

  private static void await(CountDownLatch ready) throws InterruptedException {
    if (!ready.await(2, TimeUnit.SECONDS)) {
      throw new AssertionError("setup latch remained closed");
    }
  }

  private static void awaitInFunction(CountDownLatch ready) {
    try {
      await(ready);
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new VTaskExecutionException(interrupted);
    }
  }

  private static VTask<Integer> waiting(CountDownLatch started) {
    return () -> {
      started.countDown();
      new CountDownLatch(1).await();
      throw new AssertionError("the wait has no signal");
    };
  }

  private static VTask<Integer> rollingBack(CountDownLatch started, String name) {
    return () -> {
      try {
        return waiting(started).execute();
      } catch (InterruptedException cancelled) {
        throw new IllegalStateException("rollback " + name, cancelled);
      }
    };
  }

  private static VTask<Integer> channelRead(CountDownLatch started) {
    return () -> {
      Pipe pipe = Pipe.open();
      try (var source = pipe.source(); var sink = pipe.sink()) {
        started.countDown();
        return source.read(ByteBuffer.allocate(1));
      }
    };
  }

  private static VStream<Integer> pulling(VTask<Integer> task) {
    return VStream.of(0).mapTask(_ -> task);
  }

  private static VStream<Integer> badRelease(VStream<Integer> source, String name) {
    return VStream.bracket(VTask.succeed(name), _ -> source,
        resource -> VTask.fail(new IllegalStateException("release " + resource)));
  }

  private static String timed(VStream<Integer> stream, CountDownLatch started) {
    return withStarted(observe(stream.toList().timeout(TIMEOUT)), started);
  }

  private static String withStarted(String observed, CountDownLatch started) {
    return started.getCount() == 0 ? observed : "SETUP workers missing; " + observed;
  }

  private static String observe(VTask<List<Integer>> task) {
    try {
      return "value " + task.execute();
    } catch (Throwable failure) {
      List<String> suppressed = new ArrayList<>();
      Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
      seen.add(failure);
      collectSuppressed(failure, suppressed, seen);
      Collections.sort(suppressed);
      return describe(failure) + (suppressed.isEmpty() ? "" : " + " + suppressed);
    }
  }

  private static void collectSuppressed(Throwable root, List<String> names, Set<Throwable> seen) {
    for (Throwable child : root.getSuppressed()) {
      if (seen.add(child)) {
        names.add(describe(child));
        collectSuppressed(child, names, seen);
      } else {
        names.add("duplicate " + describe(child));
      }
    }
  }

  private static String describe(Throwable failure) {
    return switch (failure) {
      case TimeoutException _ -> "timeout";
      case InterruptedException _ -> "interrupt";
      case ClosedByInterruptException _ -> "channel closed by interrupt";
      case IllegalStateException e -> e.getMessage();
      default -> failure.getClass().getSimpleName() + " " + failure.getMessage();
    };
  }
}
