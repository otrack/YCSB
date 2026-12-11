package site.ycsb.workloads;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertTrue;

import java.util.HashSet;
import java.util.Properties;
import java.util.Set;

import org.testng.annotations.Test;

import site.ycsb.Client;
import site.ycsb.WorkloadException;
import site.ycsb.measurements.Measurements;

/** The run-phase keys of several clients (insertclient, insertclients). */
public class TestCoreWorkloadInsertClients {

  private static final long RECORDS = 1000;

  private static CoreWorkload workload(Long client, Long clients) throws WorkloadException {
    Properties p = new Properties();
    p.setProperty(Client.RECORD_COUNT_PROPERTY, String.valueOf(RECORDS));
    p.setProperty(CoreWorkload.REQUEST_DISTRIBUTION_PROPERTY, "latest");
    if (client != null) {
      p.setProperty(CoreWorkload.INSERT_CLIENT_PROPERTY, String.valueOf(client));
      p.setProperty(CoreWorkload.INSERT_CLIENTS_PROPERTY, String.valueOf(clients));
    }
    Measurements.setProperties(p);
    CoreWorkload w = new CoreWorkload();
    w.init(p);
    return w;
  }

  @Test
  public void loadedKeysAreShared() throws WorkloadException {
    CoreWorkload a = workload(0L, 5L);
    CoreWorkload b = workload(3L, 5L);
    for (long k = 0; k < RECORDS; k += 97) {
      assertEquals(a.transactionKeyName(k), b.transactionKeyName(k));
      assertEquals(a.transactionKeyName(k),
          CoreWorkload.buildKeyName(k, a.zeropadding, a.orderedinserts));
    }
  }

  @Test
  public void insertedKeysAreDisjoint() throws WorkloadException {
    Set<String> seen = new HashSet<>();
    for (long c = 0; c < 5; c++) {
      CoreWorkload w = workload(c, 5L);
      for (long k = RECORDS; k < RECORDS + 200; k++) {
        assertTrue(seen.add(w.transactionKeyName(k)), "key inserted twice: " + k);
      }
    }
    // Together, the clients cover recordcount .. recordcount + 5*200 - 1 exactly
    for (long k = RECORDS; k < RECORDS + 1000; k++) {
      assertTrue(seen.contains(CoreWorkload.buildKeyName(k, 1, false)));
    }
  }

  @Test
  public void oneClientIsUnchanged() throws WorkloadException {
    CoreWorkload plain = workload(null, null);
    CoreWorkload one = workload(0L, 1L);
    for (long k = 0; k < RECORDS + 100; k += 7) {
      String key = CoreWorkload.buildKeyName(k, plain.zeropadding, plain.orderedinserts);
      assertEquals(plain.transactionKeyName(k), key);
      assertEquals(one.transactionKeyName(k), key);
    }
    assertNotEquals(workload(1L, 2L).transactionKeyName(RECORDS), plain.transactionKeyName(RECORDS));
  }
}
