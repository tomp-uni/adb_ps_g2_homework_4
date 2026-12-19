package adb_homework_4.Task_4;

import java.util.ArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Extends Java's runnable Interface with an additional rollback() method. And other stuff you need to manage transactions and avoid or release deadlocks.
 * 
 * For deadlock detection the Transaction should known what locks the hold, and what type they are.
 * @author b1074672
 *
 */
public abstract class TransactionDetection implements Runnable{
	/**
	 * In this list you should manage all the read locks the transaction currently holds.
	 */
	ArrayList<Integer> myReadLocks = new ArrayList<Integer>();
	/**
	 * In this list you should manage all the write locks the transaction currently holds.
	 */
	ArrayList<Integer> myWriteLocks = new ArrayList<Integer>();
	/**
	 * true should indicate that the transaction was rolled back and thus needs t be started again.
	 */
	AtomicBoolean isRolledBack = new AtomicBoolean(false);
	static final AtomicLong TimestampTrack = new AtomicLong();
	/** Start time of the transaction (Writer.run(), each Reader query). Kept on restart. Task 4: the youngest one in a cycle is aborted. */
	volatile long timestamp;
	/** Task 4: tuple this transaction waits for, i.e. its outgoing edge in the wait-for graph */
	volatile int waitsFor = WaitForGraph.NOT_WAITING;
	/** Task 4: tuple this transaction was waiting for when it was aborted (only used by its own thread) */
	int lostTuple;

	public boolean begin_of_transaction() {
		//clear just in case there are locks remaining from last execution attemp
		myReadLocks.clear();
		myWriteLocks.clear();
		isRolledBack.set(false);
		return true;
	}
	
	public ArrayList<Integer> myReadLocks() {
		return this.myReadLocks;
	}

	public ArrayList<Integer> myWriteLocks() {
		return this.myWriteLocks;
	}
	
	public abstract boolean rollback();
	
	/**
	 * If you do not change the LockingTable implementation, this method ensures that all the read locks you acquire are stored.
	 * @param id
	 */
	public void readLockGranted(final int id){
		myReadLocks.add(id);
	}
	/**
	 * If you do not change the LockingTable implementation, this method ensures that all the read locks you acquire are stored.
	 * @param id
	 */
	public void writeLockGranted(final int id){
		myWriteLocks.add(id);
	}
	
	public boolean isRolledBack() {
		return this.isRolledBack.get();
	}
	
}
