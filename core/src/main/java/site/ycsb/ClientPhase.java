/**
 * Copyright (c) 2010-2016 Yahoo! Inc., 2017 YCSB contributors All rights reserved.
 * <p>
 * Licensed under the Apache License, Version 2.0 (the "License"); you
 * may not use this file except in compliance with the License. You
 * may obtain a copy of the License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or
 * implied. See the License for the specific language governing
 * permissions and limitations under the License. See accompanying
 * LICENSE file.
 */

package site.ycsb;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * What the client threads of one phase (the warm-up, or the measured run) share: a barrier, so that the phase
 * starts once every thread has set up its client (db.init and the workload's initThread), and, with Poisson
 * arrivals, one arrival schedule for the whole process.
 *
 * <p>The set-up of hundreds of clients can take tens of seconds (it opens their connections); counting it in
 * the phase would deflate the throughput of a throttled run and shorten its useful part.  The shared
 * schedule makes the arrivals of the process a Poisson stream that any idle thread serves, as a pool of
 * sessions does: an arrival waits only when every thread is busy, and the latency from its intended time
 * charges that wait.  With a schedule per thread, a session would instead often still be busy with its
 * previous operation when its next arrival came, and the measured latency would include that self-inflicted
 * wait.
 */
public final class ClientPhase {
  private final CountDownLatch ready;
  private final AtomicLong startNs = new AtomicLong(0);
  /** Mean time between two arrivals of the process, or 0 without a shared schedule. */
  private final double meanGapNs;
  /** The intended start time of the last arrival handed out, or Long.MIN_VALUE before the first one. */
  private final AtomicLong lastArrivalNs = new AtomicLong(Long.MIN_VALUE);

  /**
   * @param threadcount the number of client threads of the phase
   * @param poissonOpsPerMs the target of the process in operations per ms, for a shared Poisson schedule, or
   *                        0 for none
   */
  public ClientPhase(int threadcount, double poissonOpsPerMs) {
    ready = new CountDownLatch(threadcount);
    meanGapNs = poissonOpsPerMs > 0 ? 1e6 / poissonOpsPerMs : 0;
  }

  /** Whether the threads share one Poisson arrival schedule. */
  public boolean hasSharedSchedule() {
    return meanGapNs > 0;
  }

  /** Called by each client thread once its set-up is over, whether it succeeded or not. */
  public void setUpDone() {
    ready.countDown();
  }

  /**
   * Waits until every client thread of the phase is set up, then returns the start time of the phase
   * (System.nanoTime), the same for every caller.
   */
  public long awaitStart() {
    boolean interrupted = false;
    while (true) {
      try {
        ready.await();
        break;
      } catch (InterruptedException e) {
        interrupted = true;
      }
    }
    if (interrupted) {
      Thread.currentThread().interrupt();
    }
    startNs.compareAndSet(0, System.nanoTime());
    return startNs.get();
  }

  /**
   * Waits at most {@code timeoutSec} seconds for every client thread to be set up.
   * @return whether they all are
   */
  public boolean awaitSetUp(long timeoutSec) throws InterruptedException {
    return ready.await(timeoutSec, TimeUnit.SECONDS);
  }

  /** The intended start time of the next arrival of the shared schedule, which starts with the phase. */
  public long nextArrivalNs() {
    long origin = awaitStart();
    while (true) {
      long prev = lastArrivalNs.get();
      long base = prev == Long.MIN_VALUE ? origin : prev;
      long gap = (long) (-Math.log(1.0 - ThreadLocalRandom.current().nextDouble()) * meanGapNs);
      if (lastArrivalNs.compareAndSet(prev, base + gap)) {
        return base + gap;
      }
    }
  }
}
