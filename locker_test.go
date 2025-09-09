package pgxmagic

import (
	"fmt"
	"github.com/stretchr/testify/require"
	"sync"
	"testing"
)

func newTestLocker(t *testing.T) *Locker {
	l := NewLocker(newTestPool(t))
	t.Cleanup(func() {
		// Ensure conns are released back into the pool so the pool can close
		l.conn.releaseAllRefs()

		// Close all the connections, ensures locks get released promptly, so the same lock name can
		// be safely reused between tests.
		l.conn.pool.Close()
	})

	return l
}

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
	})

	// Ensures that failure of the conn (simulated by closing it) doesn't leave Locker in a broken state.
	// Locks will be released, but
	t.Run("Autorelease", func(t *testing.T) {
		l := newTestLocker(t)

		acquired, err := l.TryLock(t.Context(), "mylock")
		require.NoError(t, err)
		require.True(t, acquired)

		// Close this conn
		_ = l.conn.conn.Conn().Close(t.Context())

		// Ensure lock can be acquired again.
		acquired, err = l.TryLock(t.Context(), "mylock")
		require.NoError(t, err)
		require.True(t, acquired)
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
