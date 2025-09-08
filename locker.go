package pgxmagic

import (
	"context"
	"fmt"
	"github.com/jackc/pgx/v5/pgxpool"
	"hash/fnv"
	"math"
	"sync"
	"time"
)

// Locker implements a basic distributed lock using session-level advisory locks, which have useful properties:
// (1) Locks are auto-released if a connection session ends, e.g. the client crashes, and
// (2) Locking and unlocking don't write, and so rule out any risk of table bloat.
//
// As with any distributed lock, there are trade-offs: Locks can end up "held" by multiple instances (from the
// perspective of that instance) if the connection to the postgres server is lost after acquisition, as locks are
// auto-released at the end of a connection session, and there is no way to know when a session has failed short
// of trying to use it.
//
// In the real world this should be fine -- CertMagic uses locks to reduce redundant expensive work rather than
// to prevent data races, and postgres connections tend to be extremely stable.
type Locker struct {
	mu   sync.Mutex // guards concurrent usage of the underlying conn - can't send two queries at once
	conn *connRefCounter
}

func NewLocker(pool *pgxpool.Pool) *Locker {
	return &Locker{conn: newRefCounter(pool)}
}

// Lock acquires the lock 'name', blocking until it can do so.
// If the lock is already held, its status is polled every 1s.
func (l *Locker) Lock(ctx context.Context, name string) error {
try:
	acquired, err := l.TryLock(ctx, name)
	if err != nil {
		return err
	}

	// Poll every 1s for lock to be released.
	// For CertMagic use-cases this should be often enough.
	if !acquired {
		select {
		case <-ctx.Done():
			return fmt.Errorf("while polling for lock release: %w", context.Cause(ctx))
		case <-time.After(time.Second):
			goto try
		}
	}

	return nil
}

func (l *Locker) TryLock(ctx context.Context, name string) (acquired bool, err error) {
	// A single *pgxpool.Conn must be acquired while lock is held, as locks are session-level.
	// Releasing the conn back into the pool risk the conn being closed and its locks being released.
	var conn *pgxpool.Conn
	conn, err = l.conn.acquireRef(ctx)
	if err != nil {
		err = fmt.Errorf("acquiring conn ref: %w", err)
		return
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	// pg_locks deals in 2x 32bit oids. pg_try_advisory_lock(bigint) exists for convenience only.
	classid, objid := l.lockId(name)

	// Since this is a session (connection) level advisory lock, it should be impossible for an error to be
	// returned if the lock was acquired, even in the case of connection failure, as the lock would auto-unlock.
	// Filtering by pid should avoid permission issues
	sql := `
		WITH already_held_by_this_session AS (
			SELECT 1 FROM pg_locks
				WHERE locktype = 'advisory'
				  AND classid = $1::oid
				  AND objid = $2::oid
				  AND pid = pg_backend_pid()
				  AND granted = true
		)
		SELECT CASE
    		WHEN EXISTS (SELECT 1 FROM already_held_by_this_session) THEN false
    		ELSE pg_try_advisory_lock($1::int, $2::int)
		END`
	err = conn.QueryRow(ctx, sql, classid, objid).Scan(&acquired)
	if err != nil {
		// Assume all errors are terminal to the connection
		// Release all refs to ensure underlying *pgxpool.Conn gets released - prevent reuse of broken conn.
		l.conn.releaseAllRefs()

		err = fmt.Errorf("pg_try_advisory_lock: %w", err)
		return
	}

	// Return *without* releasing the conn reference
	// Keeping a ref ensures this conn session will be reused when attempting a future unlock.
	if acquired {
		return
	}

	// Release the ref added at the start of this method.
	l.conn.releaseRef()

	return
}

func (l *Locker) Unlock(ctx context.Context, name string) error {
	// Acquire a conn reference for the unlock op.
	// This is *additional* to the ref acquired in Lock.
	conn, err := l.conn.acquireRef(ctx)
	if err != nil {
		return fmt.Errorf("acquiring conn ref: %w", err)
	}
	defer l.conn.releaseRef()

	l.mu.Lock()
	defer l.mu.Unlock()

	// Note: this can return an error but still unlock,
	// e.g. if the network connection failed after unlock succeeded.
	classid, objid := l.lockId(name)
	_, err = conn.Exec(ctx, "SELECT pg_advisory_unlock($1, $2)", classid, objid)
	if err != nil {
		// Conn gets auto-closed when pgx detects it is no longer usable.
		// Release all refs to ensure underlying *pgxpool.Conn gets released - prevent reuse of broken conn.
		l.conn.releaseAllRefs()

		return fmt.Errorf("pg_advisory_unlock: %w", err)
	}
	// Unlock succeeded, or lock was somehow not held in postgres, maybe server restarted?)

	// Remove the ref originally added by the successful Lock.
	l.conn.releaseRef()

	return nil
}

func (l *Locker) lockId(name string) (classid, objid int32) {
	h := fnv.New64a()
	_, _ = h.Write([]byte(name))
	id := int64(h.Sum64())

	classid = int32(id >> 32)
	objid = int32(id & 0xFFFFFF)
	return classid, objid
}

// connRefCounter manages references to a single *pgxpool.Conn, acquiring it when needed, and releasing it
// when there are no more references to it.
//
// Used to ensure a consistent conn is used when a lock is held, whilst also not being greedy and holding a conn
// when unnecessary. So in steady state, no conn is held.
type connRefCounter struct {
	pool *pgxpool.Pool

	mu    sync.Mutex
	count int
	conn  *pgxpool.Conn
}

func newRefCounter(pool *pgxpool.Pool) *connRefCounter {
	return &connRefCounter{pool: pool}
}

func (c *connRefCounter) acquireRef(ctx context.Context) (*pgxpool.Conn, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.count++

	// Conn already acquired
	if c.count > 1 {
		if !c.conn.Conn().IsClosed() {
			return c.conn, nil
		}
		// ...but it failed and was closed.
		// Release back to the pool and replace it below, so the caller gets a working conn.
		c.conn.Release()
	}

	var err error
	c.conn, err = c.pool.Acquire(ctx)
	return c.conn, err
}

func (c *connRefCounter) releaseRefs(n int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.count = max(0, c.count-n)

	// Conn is still needed
	if c.count > 0 {
		return
	}

	c.conn.Release()
}

func (c *connRefCounter) releaseRef() {
	c.releaseRefs(1)
}

func (c *connRefCounter) releaseAllRefs() {
	c.releaseRefs(math.MaxInt)
}
