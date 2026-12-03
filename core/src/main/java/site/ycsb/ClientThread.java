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

import site.ycsb.measurements.Measurements;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.locks.LockSupport;

/**
 * A thread for executing transactions or data inserts to the database.
 */
public class ClientThread implements Runnable {
  /**
   * The arrival process of a throttled thread (-target): "deterministic" (default), one operation
   * every 1/rate, or "poisson", exponential gaps of mean 1/rate. Either way a late operation is not
   * skipped, and the latency measured from the intended start time charges the lag to the system.
   */
  public static final String TARGET_ARRIVAL_PROPERTY = "target.arrival";
  // Counts down each of the clients completing.
  private final CountDownLatch completeLatch;

  private static boolean spinSleep;
  private DB db;
  private boolean dotransactions;
  private Workload workload;
  private int opcount;
  private double targetOpsPerMs;

  private int opsdone;
  private int threadid;
  private int threadcount;
  private Object workloadstate;
  private Properties props;
  private long targetOpsTickNs;
  /** Poisson arrivals (exponential gaps of mean targetOpsTickNs) rather than a fixed spacing. */
  private boolean poissonArrivals;
  /** With Poisson arrivals: the intended start time of the next operation, and how many it accounts for. */
  private long nextDeadlineNs;
  private int scheduledOps;
  private java.util.Random arrivalRandom;
  /** Whether nextDeadlineNs holds an arrival of the shared schedule. */
  private boolean claimedArrival;
  /** What the threads of the phase share (start barrier, Poisson schedule), or null. */
  private ClientPhase phase;
  private final Measurements measurements;

  /**
   * Constructor.
   *
   * @param db                   the DB implementation to use
   * @param dotransactions       true to do transactions, false to insert data
   * @param workload             the workload to use
   * @param props                the properties defining the experiment
   * @param opcount              the number of operations (transactions or inserts) to do
   * @param targetperthreadperms target number of operations per thread per ms
   * @param completeLatch        The latch tracking the completion of all clients.
   */
  public ClientThread(DB db, boolean dotransactions, Workload workload, Properties props, int opcount,
                      double targetperthreadperms, CountDownLatch completeLatch) {
    this.db = db;
    this.dotransactions = dotransactions;
    this.workload = workload;
    this.opcount = opcount;
    opsdone = 0;
    if (targetperthreadperms > 0) {
      targetOpsPerMs = targetperthreadperms;
      targetOpsTickNs = (long) (1000000 / targetOpsPerMs);
    }
    this.props = props;
    String arrival = props.getProperty(TARGET_ARRIVAL_PROPERTY, "deterministic");
    switch (arrival) {
    case "deterministic":
      poissonArrivals = false;
      break;
    case "poisson":
      poissonArrivals = true;
      break;
    default:
      throw new IllegalArgumentException(TARGET_ARRIVAL_PROPERTY + " must be deterministic or poisson, not "
          + arrival);
    }
    measurements = Measurements.getMeasurements();
    spinSleep = Boolean.valueOf(this.props.getProperty("spin.sleep", "false"));
    this.completeLatch = completeLatch;
  }

  public void setThreadId(final int threadId) {
    threadid = threadId;
  }

  public ClientPhase getPhase() {
    return phase;
  }

  public void setPhase(final ClientPhase clientPhase) {
    phase = clientPhase;
  }

  public void setThreadCount(final int threadCount) {
    threadcount = threadCount;
  }

  public int getOpsDone() {
    return opsdone;
  }

  @Override
  public void run() {
    try {
      db.init();
    } catch (DBException e) {
      e.printStackTrace();
      e.printStackTrace(System.out);
      setUpDone();
      return;
    }

    try {
      workloadstate = workload.initThread(props, threadid, threadcount);
    } catch (WorkloadException e) {
      e.printStackTrace();
      e.printStackTrace(System.out);
      setUpDone();
      return;
    }

    // Start with the other threads of the phase, once all of them are set up
    setUpDone();
    if (phase != null) {
      phase.awaitStart();
    }

    //NOTE: Switching to using nanoTime and parkNanos for time management here such that the measurements
    // and the client thread have the same view on time.

    //spread the thread operations out so they don't all hit the DB at the same time
    // GH issue 4 - throws exception if _target>1 because random.nextInt argument must be >0
    // and the sleep() doesn't make sense for granularities < 1 ms anyway
    if ((targetOpsPerMs > 0) && (targetOpsPerMs <= 1.0) && !poissonArrivals) {
      // nextLong: at under 1 op/s per thread the tick exceeds Integer.MAX_VALUE ns (2.1 s), and the former
      // nextInt((int) tick) threw on the negative bound, killing the thread before its first operation.
      long randomMinorDelay = ThreadLocalRandom.current().nextLong(targetOpsTickNs);
      sleepUntil(System.nanoTime() + randomMinorDelay);
    }
    try {
      if (dotransactions) {
        long startTimeNanos = System.nanoTime();
        if (sharedArrivals()) {
          // The first operation waits for its arrival too
          throttleNanos(startTimeNanos);
        }

        while (((opcount == 0) || (opsdone < opcount)) && !workload.isStopRequested()) {
          
          try {
            db.start();
            if (!workload.doTransaction(db, workloadstate)) {
              db.abort();
              if (opcount!=0) {
                opsdone++; // count when there is a target number of operations to do (to not mess up with -s)
              }
            } else {
              db.commit();
              opsdone++;
            }
          } catch (Exception e) {
            try {
              db.abort();
            } catch (Exception ae) {
              ae.printStackTrace(System.out);
            }
          }

          throttleNanos(startTimeNanos);
        }
      } else {
        long startTimeNanos = System.nanoTime();

        while (((opcount == 0) || (opsdone < opcount)) && !workload.isStopRequested()) {

          try {
            db.start();
            if (!workload.doInsert(db, workloadstate)) {
              db.abort();
              if (opcount!=0) {
                opsdone++; // same here
              }
            }
            db.commit();
            opsdone++;
          } catch (Exception e) {
            try {
              db.abort();
            } catch (Exception ae) {
              ae.printStackTrace(System.out);
            }
          }

          throttleNanos(startTimeNanos);
        }
      }
    } catch (Exception e) {
      e.printStackTrace();
      e.printStackTrace(System.out);
      System.exit(0);
    }

    try {
      measurements.setIntendedStartTimeNs(0);
      db.cleanup();
    } catch (DBException e) {
      e.printStackTrace();
      e.printStackTrace(System.out);
    } finally {
      completeLatch.countDown();
    }
  }

  /** Longest uninterrupted park, so that a thread with a long gap ahead still notices a stop request. */
  private static final long MAX_PARK_NS = 100_000_000L;

  /**
   * Sleeps until {@code deadline}, or until the workload is asked to stop: at a low rate per thread a
   * gap can last seconds, and sleeping through it would stretch the run (and deflate its throughput)
   * well past maxexecutiontime.
   */
  private void sleepUntil(long deadline) {
    long now = System.nanoTime();
    while (now < deadline && !workload.isStopRequested()) {
      if (!spinSleep) {
        LockSupport.parkNanos(Math.min(deadline - now, MAX_PARK_NS));
      }
      now = System.nanoTime();
    }
  }

  private void throttleNanos(long startTimeNanos) {
    //throttle the operations
    if (targetOpsPerMs > 0) {
      // delay until next tick
      long deadline;
      if (sharedArrivals()) {
        // The next arrival of the process, once the previous operation completed; a failed one (not counted
        // in opsdone) is retried at once with the same intended start time
        if (!claimedArrival || scheduledOps < opsdone) {
          nextDeadlineNs = phase.nextArrivalNs();
          scheduledOps = opsdone;
          claimedArrival = true;
        }
        deadline = nextDeadlineNs;
      } else if (poissonArrivals) {
        // The first arrival comes after an exponential gap too, which also spreads the threads out.
        if (scheduledOps == 0 && nextDeadlineNs == 0) {
          nextDeadlineNs = startTimeNanos + exponentialGapNs();
        }
        // One gap per completed operation: a failed one (not counted in opsdone) is retried at once,
        // with the same intended start time, as with the fixed spacing.
        while (scheduledOps < opsdone) {
          nextDeadlineNs += exponentialGapNs();
          scheduledOps++;
        }
        deadline = nextDeadlineNs;
      } else {
        deadline = startTimeNanos + opsdone * targetOpsTickNs;
      }
      sleepUntil(deadline);
      measurements.setIntendedStartTimeNs(deadline);
    }
  }

  private void setUpDone() {
    if (phase != null) {
      phase.setUpDone();
    }
  }

  /** Whether this thread takes its arrivals from the Poisson schedule shared by the process. */
  private boolean sharedArrivals() {
    return poissonArrivals && targetOpsPerMs > 0 && phase != null && phase.hasSharedSchedule();
  }

  /** An exponential inter-arrival time of mean targetOpsTickNs. */
  private long exponentialGapNs() {
    if (arrivalRandom == null) {
      arrivalRandom = new java.util.Random(31L * threadid + System.nanoTime());
    }
    return (long) (-Math.log(1.0 - arrivalRandom.nextDouble()) * targetOpsTickNs);
  }

  /**
   * The total amount of work this thread is still expected to do.
   */
  int getOpsTodo() {
    int todo = opcount - opsdone;
    return todo < 0 ? 0 : todo;
  }
}
