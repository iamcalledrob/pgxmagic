package pgxmagic

import (
	"context"
	"fmt"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	"strings"
	"sync"
	"testing"
	"time"
)

func newTestLocker(t *testing.T, tracers ...pgx.QueryTracer) *Locker {
	t.Helper()
	l := NewLocker(newTestPool(t, tracers...))
	t.Cleanup(func() {
		// Ensure conns are released back into the pool so the pool can close
		l.conn.releaseAllRefs()

		// Close all the connections, ensures locks get released promptly, so the same lock name can
		// be safely reused between tests.
		l.conn.pool.Close()
	})

	return l
}

// Hold the first advisory-lock query until its caller's deadline. The second
// caller can then enter TryLock while the first one still owns the mutex.
type pauseFirstLockQuery struct {
	once    sync.Once
	started chan struct{}
}

func (p *pauseFirstLockQuery) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if strings.Contains(data.SQL, "pg_try_advisory_lock") {
		p.once.Do(func() {
			close(p.started)
			<-ctx.Done()
		})
	}
	return ctx
}

func (*pauseFirstLockQuery) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func TestLocker(t *testing.T) {

	t.Run("LockUnlock", func(t *testing.T) {
		l := newTestLocker(t)
		err := l.Lock(t.Context(), "mylock")
		require.NoError(t, err)

		err = l.Unlock(t.Context(), "mylock")
		require.NoError(t, err)
	})

	t.Run("SingleLockHolder", func(t *testing.T) {
		l := newTestLocker(t)

		acquired, err := l.TryLock(t.Context(), "mylock")
		require.NoError(t, err)
		require.True(t, acquired)

		// Second attempt should fail - lock already held
		acquired, err = l.TryLock(t.Context(), "mylock")
		require.NoError(t, err)
		require.False(t, acquired)

		err = l.Unlock(t.Context(), "mylock")
		require.NoError(t, err)

		// Should now succeed
		acquired, err = l.TryLock(t.Context(), "mylock")
		require.NoError(t, err)
		require.True(t, acquired)
	})

	// Ensures that locks with different names act independently
	t.Run("DistinctByName", func(t *testing.T) {
		l := newTestLocker(t)

		// Ensure two differently named locks can be held simultaneously
		acquired, err := l.TryLock(t.Context(), "mylock1")
		require.NoError(t, err)
		require.True(t, acquired)
		acquired, err = l.TryLock(t.Context(), "mylock2")
		require.NoError(t, err)
		require.True(t, acquired)

		// Ensure unlocking the second lock doesn't unlock the first
		err = l.Unlock(t.Context(), "mylock2")
		require.NoError(t, err)
		acquired, err = l.TryLock(t.Context(), "mylock1")
		require.NoError(t, err)
		require.False(t, acquired)
	})

	// Ensures Unlock doesn't error if it's called when the lock is not held.
	// Important because the lock can be lost if the connection is interrupted.
	t.Run("ExtraUnlockNoop", func(t *testing.T) {
		l := newTestLocker(t)
		err := l.Unlock(t.Context(), "mylock")
		require.NoError(t, err)

		// Ensure locks can still be acquired
		var acquired bool
		acquired, err = l.TryLock(t.Context(), "mylock")
		require.NoError(t, err)
		require.True(t, acquired)

		// An extra unlock must not release the session holding another lock.
		require.NoError(t, l.Unlock(t.Context(), "other"))
		require.EqualValues(t, 1, l.conn.pool.Stat().AcquiredConns())
		require.NoError(t, l.Unlock(t.Context(), "mylock"))
		require.Zero(t, l.conn.pool.Stat().AcquiredConns())
	})

	// Ensures that failure of the conn (simulated by closing it) doesn't leave Locker in a broken state.
	t.Run("Autorelease", func(t *testing.T) {
		l := newTestLocker(t)

		acquired, err := l.TryLock(t.Context(), "mylock")
		require.NoError(t, err)
		require.True(t, acquired)

		// Close this conn
		_ = l.conn.conn.Conn().Close(t.Context())

		// Ensure the replacement session keeps only its own references.
		acquired, err = l.TryLock(t.Context(), "mylock")
		require.NoError(t, err)
		require.True(t, acquired)
		require.NoError(t, l.Unlock(t.Context(), "mylock"))
		require.Zero(t, l.conn.pool.Stat().AcquiredConns())
	})

	t.Run("ConnReleasedToPool", func(t *testing.T) {
		l := newTestLocker(t)
		err := l.Lock(t.Context(), "mylock")
		require.NoError(t, err)

		err = l.Unlock(t.Context(), "mylock")
		require.NoError(t, err)

		// Ensure there are 0 acquired conns
		require.EqualValues(t, l.conn.pool.Stat().AcquiredConns(), 0)
	})

	t.Run("ConcurrentQueryTimeout", func(t *testing.T) {
		pause := &pauseFirstLockQuery{started: make(chan struct{})}
		l := newTestLocker(t, pause)
		require.NoError(t, l.conn.pool.Ping(t.Context()))

		name := t.Name()
		ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
		defer cancel()
		first := make(chan error, 1)
		go func() {
			_, err := l.TryLock(ctx, name)
			first <- err
		}()

		select {
		case <-pause.started:
		case err := <-first:
			t.Fatalf("first TryLock returned before reaching the query: %v", err)
		}

		// The waiter must not use the connection released by the timed-out query.
		acquired, err := l.TryLock(t.Context(), name)
		require.ErrorIs(t, <-first, context.DeadlineExceeded)
		require.NoError(t, err)
		require.True(t, acquired)
		require.NoError(t, l.Unlock(t.Context(), name))
		require.Zero(t, l.conn.pool.Stat().AcquiredConns())
	})

	t.Run("CanceledAcquire", func(t *testing.T) {
		l := newTestLocker(t)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		_, err := l.TryLock(ctx, t.Name())
		require.ErrorIs(t, err, context.Canceled)

		// A failed pool acquisition must not leave a reference behind.
		acquired, err := l.TryLock(t.Context(), t.Name())
		require.NoError(t, err)
		require.True(t, acquired)
		require.NoError(t, l.Unlock(t.Context(), t.Name()))
		require.Zero(t, l.conn.pool.Stat().AcquiredConns())
	})

	t.Run("CanceledQueryWithLockHeld", func(t *testing.T) {
		l := newTestLocker(t)
		require.NoError(t, l.Lock(t.Context(), "held"))
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		_, err := l.TryLock(ctx, "other")
		require.ErrorIs(t, err, context.Canceled)
		require.EqualValues(t, 1, l.conn.pool.Stat().AcquiredConns())

		// An unlock canceled before it reaches PostgreSQL can be retried.
		require.ErrorIs(t, l.Unlock(ctx, "held"), context.Canceled)
		require.EqualValues(t, 1, l.conn.pool.Stat().AcquiredConns())
		require.NoError(t, l.Unlock(t.Context(), "held"))
		require.Zero(t, l.conn.pool.Stat().AcquiredConns())
	})

	// Hammer 5 locks mercilessly, ensure nothing gets stuck.
	t.Run("Hammer", func(t *testing.T) {
		l := newTestLocker(t)

		type acquisition struct {
			name string
			err  error
		}

		// Locks 5 different named locks 1000 times each
		lockedCh := make(chan acquisition)
		var lockWg sync.WaitGroup
		for i := 0; i < 1000; i++ {
			for j := 0; j < 5; j++ {
				lockWg.Add(1)
				go func() {
					name := fmt.Sprintf("mylock_%d", j)
					err := l.Lock(t.Context(), name)
					lockedCh <- acquisition{name: name, err: err}
					lockWg.Done()
				}()
			}
		}

		// To exit for range loop below
		go func() {
			lockWg.Wait()
			close(lockedCh)
		}()

		// Unlock locks as soon as they are acquired
		var unlockWg sync.WaitGroup
		for a := range lockedCh {
			require.NoError(t, a.err)
			unlockWg.Add(1)

			go func() {
				err := l.Unlock(t.Context(), a.name)
				require.NoError(t, err)
				unlockWg.Done()
			}()
		}

		unlockWg.Wait()

		// Ensure conn was released back to the pool and we haven't leaked a reference
		require.EqualValues(t, l.conn.pool.Stat().AcquiredConns(), 0)
	})
}

// Postgres is finnicky regarding oids, ensure that any string can be hashed into a suitable oid
func FuzzLockName(f *testing.F) {
	f.Fuzz(func(t *testing.T, s string) {
		l := newTestLocker(t)
		err := l.Lock(t.Context(), s)
		require.NoError(t, err)

		err = l.Unlock(t.Context(), s)
		require.NoError(t, err)
	})
}
