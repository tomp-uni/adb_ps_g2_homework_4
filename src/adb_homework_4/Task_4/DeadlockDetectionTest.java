package adb_homework_4.Task_4;

import java.io.ByteArrayOutputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.util.Arrays;
import java.util.HashSet;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReferenceArray;

/**
 * Task 4: tests for the deadlock detection, from small to large. Plain Java, just run main().
 * (1) graph only, (2) rollback only, (3) one real deadlock with two threads, (4) stress test on a small table with many deadlocks.
 */
public class DeadlockDetectionTest {
	static final PrintStream OUT = System.out;
	static int failed = 0;

	static void check(String name, boolean ok) {
		OUT.println((ok ? "OK     " : "FAILED ")+name);
		if(!ok) failed++;
	}

	/** Small table without the console output of the infrastructure. */
	static LockingTableDetection smallTable(int tuples, int tasks, int queries) {
		LockingTableDetection.numTuples = tuples;
		LockingTableDetection.numTasks = tasks;
		LockingTableDetection.numQueriesPerTask = queries;
		return new LockingTableDetection(LockingTableDetection.REPEATABLE_READ);
	}

	/** Runs the task and returns false if it did not finish in time, i.e. there is an unresolved deadlock. */
	static boolean finishes(Runnable task, int seconds) throws InterruptedException {
		Thread t = new Thread(task);
		t.setDaemon(true);
		t.start();
		t.join(seconds*1000L);
		return !t.isAlive();
	}

	/**
	 * (1) Transaction i has timestamp i+1, holds tuple i and waits for tuple waitsFor[i]. Transaction 0 checks for a deadlock.
	 * @return index of the aborted transaction, -1 if nobody was aborted
	 */
	static int victimOf(LockingTableDetection table, int... waitsFor) {
		AtomicReferenceArray<TransactionDetection> lockOwner = new AtomicReferenceArray<TransactionDetection>(waitsFor.length);
		TransactionDetection[] t = new TransactionDetection[waitsFor.length];
		for(int i=0;i<t.length;i++) {
			t[i] = new WriterDetection(i, table);
			t[i].timestamp = i+1;
			t[i].waitsFor = waitsFor[i];
			lockOwner.set(i, t[i]);
		}
		WaitForGraph graph = new WaitForGraph(lockOwner);
		graph.checkForDeadlock(t[0]);
		graph.checkForDeadlock(t[0]); // a second check must not abort another transaction
		int victim = -1, count = 0;
		for(int i=0;i<t.length;i++) {
			if(t[i].isRolledBack()) {
				victim = i;
				count++;
			}
		}
		return count > 1 ? -2 : victim;
	}

	static void testGraph() {
		final int RUNS = WaitForGraph.NOT_WAITING;
		LockingTableDetection table = smallTable(100, 10, 3);
		check("graph: cycle of 2, youngest is aborted", victimOf(table, 1, 0) == 1);
		check("graph: cycle of 3, youngest is aborted", victimOf(table, 2, 0, 1) == 2);
		check("graph: chain 0 -> 1 -> 2 without cycle, nobody is aborted", victimOf(table, 1, 2, RUNS) == -1);
		check("graph: 0 waits for cycle 1 <-> 2, but is not part of it, 0 aborts nobody", victimOf(table, 1, 2, 1) == -1);
	}

	/** (2) A writer updates its tuples and is rolled back: old values are back and all locks are free. */
	static void testRollback() throws InterruptedException {
		LockingTableDetection table = smallTable(100, 10, 5);
		WriterDetection w = new WriterDetection(0, table);
		double[][] before = new double[100][];
		for(int tid=0;tid<100;tid++) before[tid] = table.getTuple(tid).clone();
		boolean changed = true;
		for(int tid : w.ids_to_update) {
			table.getWriteLock(tid, w);
			w.beforeImages.add(table.update(tid, w.task, -1));
			changed &= !Arrays.equals(before[tid], table.getTuple(tid));
		}
		w.rollback();
		boolean restored = true;
		for(int tid=0;tid<100;tid++) restored &= Arrays.equals(before[tid], table.getTuple(tid));
		check("rollback: old values restored", changed && restored);
		check("rollback: all locks released", allLocksFree(table));
	}

	/** Another transaction can lock every tuple. */
	static boolean allLocksFree(LockingTableDetection table) throws InterruptedException {
		WriterDetection other = new WriterDetection(0, table);
		return finishes(() -> {
			for(int tid=0;tid<LockingTableDetection.numTuples;tid++) table.getWriteLock(tid, other);
		}, 10);
	}

	/** (3) A locks 0 then 1, B locks 1 then 0. The barrier makes sure that both hold their first lock -> always a deadlock. */
	static void testTwoThreads() throws InterruptedException {
		LockingTableDetection table = smallTable(100, 10, 3);
		CyclicBarrier bothHoldOneLock = new CyclicBarrier(2);
		AtomicInteger gotBoth = new AtomicInteger();
		WriterDetection[] w = new WriterDetection[2];
		Thread[] threads = new Thread[2];
		for(int i=0;i<2;i++) {
			final int me = i;
			w[me] = new WriterDetection(me, table);
			w[me].timestamp = me+1;
			threads[me] = new Thread(() -> {
				table.getWriteLock(me, w[me]);
				w[me].beforeImages.add(table.update(me, me, -1));
				try {
					bothHoldOneLock.await();
				} catch (Exception e) {
					e.printStackTrace();
				}
				if(table.getWriteLock(1-me, w[me])) {
					gotBoth.incrementAndGet();
				}else {
					w[me].rollback();
				}
			});
			threads[me].setDaemon(true);
			threads[me].start();
		}
		for(Thread t : threads) t.join(10000);
		check("two threads: exactly one deadlock, the younger one is aborted, the older one gets both locks",
				table.waitForGraph.cyclesFound.get() == 1 && gotBoth.get() == 1 && !w[0].isRolledBack() && w[1].isRolledBack());
	}

	/** (4) Many writers on few tuples, so that writers also deadlock with each other. */
	static void stress(String name, int tuples, int queries, boolean withReader) throws InterruptedException {
		LockingTableDetection table = smallTable(tuples, 10, queries);
		table.runReader = withReader;
		double[][] before = new double[tuples][];
		for(int tid=0;tid<tuples;tid++) before[tid] = table.getTuple(tid).clone();

		PrintStream err = System.err;
		ByteArrayOutputStream errors = new ByteArrayOutputStream(); // the reader reports anomalies that its isolation level forbids here
		System.setErr(new PrintStream(errors, true));
		boolean finished = finishes(table::run, 120);
		System.setErr(err);

		check(name+": all writers finish ("+table.waitForGraph.cyclesFound+" deadlocks)", finished && table.tasksFinished.get() == 10);
		check(name+": there were deadlocks to resolve", table.waitForGraph.cyclesFound.get() > 0);
		check(name+": no exception"+(withReader ? ", reader saw no uncommitted and no non repeatable read" : ""), errors.size() == 0);
		if(!finished) return;

		HashSet<Integer> written = new HashSet<Integer>();
		for(WriterDetection w : table.myWriter) for(int tid : w.ids_to_update) written.add(tid);
		boolean correct = true;
		for(int tid=0;tid<tuples;tid++) {
			final int id = tid;
			int modifiedBy = (int) table.getTuple(tid)[LockingTableDetection.MODIFIED_BY];
			if(written.contains(tid)) { // the last writer must be one that has this tuple in its list
				correct &= modifiedBy >= 0 && Arrays.stream(table.myWriter[modifiedBy].ids_to_update).anyMatch(x -> x == id);
			}else {
				correct &= Arrays.equals(before[tid], table.getTuple(tid));
			}
		}
		check(name+": final table is correct", correct);
		check(name+": all locks released", allLocksFree(table));
	}

	public static void main(String[] args) throws InterruptedException {
		System.setOut(new PrintStream(OutputStream.nullOutputStream())); // hide the output of the infrastructure
		testGraph();
		testRollback();
		testTwoThreads();
		stress("stress, writers only", 1000, 50, false);
		stress("stress, with reader", 1000, 20, true);
		OUT.println(failed == 0 ? "ALL TESTS OK" : failed+" TESTS FAILED");
		System.exit(failed == 0 ? 0 : 1);
	}
}
