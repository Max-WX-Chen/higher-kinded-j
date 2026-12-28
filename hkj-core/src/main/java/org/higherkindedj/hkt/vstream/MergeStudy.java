// Copyright (c) 2025 - 2026 Magnus Smith
// Licensed under the MIT License. See LICENSE.md in the project root for license information.
package org.higherkindedj.hkt.vstream;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import org.higherkindedj.hkt.Unit;
import org.higherkindedj.hkt.util.Cleanup;
import org.higherkindedj.hkt.vtask.VTask;
import org.higherkindedj.hkt.vtask.spi.ScopeEngine;
import org.jspecify.annotations.Nullable;

/** Experimental variants for #2100. The baseline calls the unmodified VStreamPar.merge. */
public final class MergeStudy {
  private MergeStudy() {}

  public enum Strategy {
    GLOBAL_QUEUE,
    PER_SOURCE_QUEUE,
    GLOBAL_PERMITS_BEFORE,
    GLOBAL_PERMITS_AFTER,
    PER_SOURCE_PERMITS_BEFORE,
    PER_SOURCE_PERMITS_AFTER
  }

  @FunctionalInterface
  interface SourceStart {
    void starting(int source) throws InterruptedException;
  }

  public static <A> VStream<A> merge(List<VStream<A>> sources, Strategy strategy, int limit) {
    return merge(sources, strategy, limit, null);
  }

  static <A> VStream<A> merge(
      List<VStream<A>> sources, Strategy strategy, int limit, @Nullable SourceStart sourceStart) {
    List<VStream<A>> streams = List.copyOf(sources);
    return DeferredStream.opening(
        VTask.delay(
            () -> {
              Buffer<A> buffer =
                  switch (strategy) {
                    case GLOBAL_QUEUE -> new QueueBuffer<>(1, limit);
                    case PER_SOURCE_QUEUE -> new QueueBuffer<>(streams.size(), limit);
                    case GLOBAL_PERMITS_BEFORE -> new PermitBuffer<>(1, limit, true);
                    case GLOBAL_PERMITS_AFTER -> new PermitBuffer<>(1, limit, false);
                    case PER_SOURCE_PERMITS_BEFORE ->
                        new PermitBuffer<>(streams.size(), limit, true);
                    case PER_SOURCE_PERMITS_AFTER ->
                        new PermitBuffer<>(streams.size(), limit, false);
                  };
              return new Tail<>(Run.start(streams, buffer, sourceStart), streams.size());
            }),
        streams.toArray(VStream<?>[]::new));
  }

  private sealed interface Signal<A> {
    record Element<A>(int source, A value) implements Signal<A> {}

    record SourceDone<A>() implements Signal<A> {}

    record SourceError<A>(Throwable cause) implements Signal<A> {}

    record Closed<A>() implements Signal<A> {}
  }

  private interface Buffer<A> {
    default void beforePull(int source) throws InterruptedException {}

    default void abandonPull(int source) {}

    void publish(int source, A value) throws InterruptedException;

    void control(Signal<A> signal);

    Signal<A> take() throws InterruptedException;

    void clear();
  }

  private static int group(int source, int groups) {
    return groups == 1 ? 0 : source;
  }

  /**
   * One ordered signal queue with bounded data occupancy and room for all terminal signals.
   * Accounting per source gives a cap for each producer while preserving the same signal order.
   */
  private static final class QueueBuffer<A> implements Buffer<A> {
    private final ReentrantLock lock = new ReentrantLock(true);
    private final Condition available = lock.newCondition();
    private final List<Condition> room;
    private final ArrayDeque<Signal<A>> signals = new ArrayDeque<>();
    private final int[] buffered;
    private final int limit;

    QueueBuffer(int groups, int limit) {
      this.limit = limit;
      buffered = new int[groups];
      room = new ArrayList<>(groups);
      for (int i = 0; i < groups; i++) {
        room.add(lock.newCondition());
      }
    }

    @Override
    public void publish(int source, A value) throws InterruptedException {
      int slot = group(source, buffered.length);
      lock.lockInterruptibly();
      try {
        awaitRoom(slot);
        signals.addLast(new Signal.Element<>(source, value));
        buffered[slot]++;
        available.signal();
      } finally {
        lock.unlock();
      }
    }

    private void awaitRoom(int slot) throws InterruptedException {
      while (buffered[slot] == limit) {
        room.get(slot).await();
      }
    }

    @Override
    public void control(Signal<A> signal) {
      lock.lock();
      try {
        signals.addLast(signal);
        available.signal();
      } finally {
        lock.unlock();
      }
    }

    @Override
    public Signal<A> take() throws InterruptedException {
      lock.lock();
      try {
        while (signals.isEmpty()) {
          available.await();
        }
        Signal<A> result = signals.removeFirst();
        if (result instanceof Signal.Element<A> element) {
          int slot = group(element.source(), buffered.length);
          buffered[slot]--;
          room.get(slot).signal();
        }
        return result;
      } finally {
        lock.unlock();
      }
    }

    @Override
    public void clear() {
      lock.lock();
      try {
        signals.clear();
        for (int i = 0; i < buffered.length; i++) {
          buffered[i] = 0;
          room.get(i).signalAll();
        }
      } finally {
        lock.unlock();
      }
    }
  }

  private static final class PermitBuffer<A> implements Buffer<A> {
    private final LinkedBlockingQueue<Signal<A>> signals = new LinkedBlockingQueue<>();
    private final List<Semaphore> permits;
    private final boolean before;

    PermitBuffer(int groups, int limit, boolean before) {
      this.before = before;
      permits = new ArrayList<>(groups);
      for (int i = 0; i < groups; i++) {
        permits.add(new Semaphore(limit, true));
      }
    }

    private Semaphore permitsFor(int source) {
      return permits.get(group(source, permits.size()));
    }

    @Override
    public void beforePull(int source) throws InterruptedException {
      if (before) {
        permitsFor(source).acquire();
      }
    }

    @Override
    public void abandonPull(int source) {
      if (before) {
        permitsFor(source).release();
      }
    }

    @Override
    public void publish(int source, A value) throws InterruptedException {
      if (!before) {
        permitsFor(source).acquire();
      }
      try {
        signals.put(new Signal.Element<>(source, value));
      } catch (InterruptedException e) {
        if (!before) {
          permitsFor(source).release();
        }
        throw e;
      }
    }

    @Override
    public void control(Signal<A> signal) {
      signals.add(signal);
    }

    @Override
    public Signal<A> take() throws InterruptedException {
      Signal<A> result = TakeOnceTail.pollOrTake(signals);
      if (result instanceof Signal.Element<A> element) {
        permitsFor(element.source()).release();
      }
      return result;
    }

    @Override
    public void clear() {
      // Only used during close. The scope interrupts permit waiters and discards this run.
      signals.clear();
    }
  }

  private static <A> void runSources(
      ScopeEngine engine,
      List<VStream<A>> streams,
      Buffer<A> buffer,
      AtomicBoolean cancelled,
      @Nullable SourceStart sourceStart) {
    AtomicReferenceArray<@Nullable VStream<A>> positions =
        new AtomicReferenceArray<>(streams.size());
    for (int i = 0; i < streams.size(); i++) {
      positions.set(i, streams.get(i));
    }
    // Match the baseline. Announce completion after the source thread puts back its context.
    ScopeEngine.Joiner<Boolean, @Nullable Void> reportingEachSource =
        new ScopeEngine.Joiner<>() {
          @Override
          public boolean onComplete(ScopeEngine.Subtask<? extends Boolean> subtask) {
            if (subtask.status() == ScopeEngine.Status.FAILED) {
              fail(subtask.exception(), buffer, cancelled);
              return true;
            }
            if (subtask.get()) {
              buffer.control(new Signal.SourceDone<>());
            }
            return false;
          }

          @Override
          public @Nullable Void result() {
            return null;
          }
        };
    try (var scope = engine.open(reportingEachSource)) {
      try {
        for (int i = 0; i < streams.size(); i++) {
          int index = i;
          scope.fork(() -> consumeSource(index, positions, buffer, cancelled, sourceStart));
        }
        scope.join();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      } catch (Throwable t) {
        fail(t, buffer, cancelled);
      }
    } catch (Throwable t) {
      fail(t, buffer, cancelled);
    } finally {
      closeUnfinished(positions);
    }
  }

  private static <A> boolean consumeSource(
      int index,
      AtomicReferenceArray<@Nullable VStream<A>> positions,
      Buffer<A> buffer,
      AtomicBoolean cancelled,
      @Nullable SourceStart sourceStart) {
    try {
      if (sourceStart != null) {
        sourceStart.starting(index);
      }
      while (!cancelled.get()) {
        buffer.beforePull(index);
        boolean published = false;
        try {
          if (cancelled.get()) {
            return false;
          }
          VStream<A> current = Objects.requireNonNull(positions.get(index));
          switch (Executing.pulled(current)) {
            case VStream.Step.Emit<A> emit -> {
              positions.set(index, emit.tail());
              buffer.publish(index, emit.value());
              published = true;
            }
            case VStream.Step.Skip<A> skip -> positions.set(index, skip.tail());
            case VStream.Step.Fail<A> failure -> {
              positions.set(index, failure.tail());
              throw failure.error();
            }
            case VStream.Step.Done<A> ignored -> {
              positions.set(index, null);
              return true;
            }
          }
        } finally {
          if (!published) {
            buffer.abandonPull(index);
          }
        }
      }
    } catch (Throwable t) {
      if (t instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      fail(t, buffer, cancelled);
    }
    return false;
  }

  private static <A> void fail(Throwable failure, Buffer<A> buffer, AtomicBoolean cancelled) {
    if (!cancelled.getAndSet(true)) {
      buffer.control(new Signal.SourceError<>(failure));
    }
  }

  private static <A> void closeUnfinished(AtomicReferenceArray<@Nullable VStream<A>> positions) {
    List<VStream<?>> unfinished = new ArrayList<>(positions.length());
    for (int i = 0; i < positions.length(); i++) {
      VStream<A> position = positions.get(i);
      if (position != null) {
        unfinished.add(position);
      }
    }
    if (unfinished.isEmpty()) {
      return;
    }
    Thread closer =
        Thread.ofVirtual()
            .start(() -> Closing.closeAll(unfinished.toArray(VStream<?>[]::new)).runSafe());
    boolean interrupted = false;
    while (true) {
      try {
        closer.join();
        break;
      } catch (InterruptedException e) {
        interrupted = true;
      }
    }
    if (interrupted) {
      Thread.currentThread().interrupt();
    }
  }

  private static final class Run<A> {
    private final Buffer<A> buffer;
    private final AtomicBoolean cancelled;
    private final Thread producer;
    private final AtomicBoolean closed = new AtomicBoolean();

    private Run(Buffer<A> buffer, AtomicBoolean cancelled, Thread producer) {
      this.buffer = buffer;
      this.cancelled = cancelled;
      this.producer = producer;
    }

    static <A> Run<A> start(
        List<VStream<A>> streams, Buffer<A> buffer, @Nullable SourceStart sourceStart) {
      AtomicBoolean cancelled = new AtomicBoolean();
      ScopeEngine engine = ScopeEngine.current();
      Thread producer =
          Thread.ofVirtual()
              .start(() -> runSources(engine, streams, buffer, cancelled, sourceStart));
      return new Run<>(buffer, cancelled, producer);
    }

    Signal<A> take() throws InterruptedException {
      Signal<A> signal = buffer.take();
      if (!closed.get()) {
        return signal;
      }
      buffer.control(new Signal.Closed<>());
      if (producer.isAlive()) {
        producer.join();
      }
      return new Signal.Closed<>();
    }

    VTask<Unit> close() {
      return VTask.delay(
          () -> {
            cancelled.set(true);
            if (!closed.getAndSet(true)) {
              buffer.clear();
            }
            producer.interrupt();
            try {
              Cleanup.withInterruptCleared(producer::join);
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
            buffer.clear();
            buffer.control(new Signal.Closed<>());
            return Unit.INSTANCE;
          });
    }
  }

  private static final class Tail<A> extends TakeOnceTail<Signal<A>, A> {
    private final Run<A> run;
    private final int remainingSources;

    Tail(Run<A> run, int remainingSources) {
      this.run = run;
      this.remainingSources = remainingSources;
    }

    @Override
    Signal<A> nextSignal() throws InterruptedException {
      return run.take();
    }

    @Override
    VStream.Step<A> stepFor(Signal<A> signal) throws Throwable {
      return switch (signal) {
        case Signal.Element<A> emit ->
            new VStream.Step.Emit<>(emit.value(), new Tail<>(run, remainingSources));
        case Signal.SourceDone<A> ignored ->
            remainingSources == 1
                ? new VStream.Step.Done<>()
                : new VStream.Step.Skip<>(new Tail<>(run, remainingSources - 1));
        case Signal.SourceError<A> error -> {
          Throwable cause = error.cause();
          Closing.runAfterFailure(close(), cause);
          throw cause;
        }
        case Signal.Closed<A> ignored -> new VStream.Step.Done<>();
      };
    }

    @Override
    public VTask<Unit> close() {
      return run.close();
    }
  }
}
