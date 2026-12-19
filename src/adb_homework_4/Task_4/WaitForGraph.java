package adb_homework_4.Task_4;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReferenceArray;

/**
 * Task 4: wait-for graph with cycle detection.
 *
 * Node: a running transaction (a Writer or one Reader query). It stays the same node when it is restarted.
 * Edge T -> H: T waits for a tuple whose lock is held by H. It is not stored as an object, but derived from
 *   T.waitsFor (tuple T waits for) and lockOwner[tuple] (who holds it). So releasing a lock removes the edge automatically.
 * Every transaction waits for at most one tuple and every tuple has at most one holder (there is only one reader),
 *   so a node has at most one outgoing edge: finding a cycle = following the edges until we are back at the start.
 */
public class WaitForGraph {
	/** Value of Transaction.waitsFor if the transaction does not wait, i.e. the node has no outgoing edge. */
	static final int NOT_WAITING = -1;
	/** Print every deadlock and its victim (T1 = transaction with timestamp 1). */
	static boolean printCycles = false;

	private final AtomicReferenceArray<TransactionDetection> lockOwner;
	/** Number of resolved deadlocks. */
	final AtomicInteger cyclesFound = new AtomicInteger();

	WaitForGraph(AtomicReferenceArray<TransactionDetection> lockOwner) {
		this.lockOwner = lockOwner;
	}

	/** Follow the outgoing edge of t. Returns null if t does not wait, or the lock was released in the meantime. */
	private TransactionDetection waitsForWhom(TransactionDetection t) {
		int tid = t.waitsFor;
		return tid == NOT_WAITING ? null : lockOwner.get(tid);
	}

	/**
	 * Called by a waiting transaction after each lock timeout. If start is part of a cycle, the youngest transaction of the cycle is aborted.
	 * synchronized: only one check at a time, otherwise two transactions of the same cycle could choose a victim at the same time.
	 */
	synchronized void checkForDeadlock(final TransactionDetection start) {
		TransactionDetection t = start;
		TransactionDetection victim = start;
		String path = "T"+start.timestamp;

		// At most numTasks transactions run at the same time (thread pool size). The limit ends the loop if start only waits for a
		// cycle it is not part of. The members of that cycle find it themselves.
		for(int i=0;i<LockingTableDetection.numTasks;i++) {
			if(t.isRolledBack()) {
				return; // a victim on this path is already chosen, its rollback will release the locks
			}
			t = waitsForWhom(t);
			if(t == null) {
				return; // the path ends at a transaction that is running -> no deadlock
			}
			if(printCycles) path += " -> T"+t.timestamp;

			if(t == start) { // back at the start -> cycle
				cyclesFound.incrementAndGet();
				if(printCycles) System.out.println("Deadlock: "+path+", abort T"+victim.timestamp);
				victim.isRolledBack.set(true);
				return;
			}
			if(t.timestamp > victim.timestamp) {
				victim = t; // youngest = largest start timestamp. It is kept on restart, so nobody stays the youngest forever (no starvation)
			}
		}
	}
}
