package pgxmagic

import (
	"github.com/caddyserver/certmagic"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
	"io/fs"
	"os"
	"testing"
	"time"
)

// Common test suite to allow testing of any storage implementation (e.g. EncryptedStorage)
func testStorage(t *testing.T, cleanStorage func(t testing.TB) certmagic.Storage) {

	// Tests for locker live in locker_test.go

	t.Run("LoadNotExist", func(t *testing.T) {
		s := cleanStorage(t)
		_, err := s.Load(t.Context(), "does/not/exist.ext")
		require.ErrorIs(t, err, fs.ErrNotExist)
	})

	t.Run("StoreAndLoad", func(t *testing.T) {
		s := cleanStorage(t)
		want := []byte("lorem ipsum dolor sit amet")
		key := "foo/bar/file.ext"

		err := s.Store(t.Context(), key, want)
		require.NoError(t, err)

		var got []byte
		got, err = s.Load(t.Context(), key)
		require.NoError(t, err)

		require.EqualValues(t, want, got)
	})

	t.Run("StoreOverwritesExistingFile", func(t *testing.T) {
		s := cleanStorage(t)
		want := []byte("lorem ipsum dolor sit amet")
		key := "foo/bar/file.ext"

		// Store initial file
		err := s.Store(t.Context(), key, []byte("old data"))
		require.NoError(t, err)

		// Overwrite it
		err = s.Store(t.Context(), key, want)
		require.NoError(t, err)

		var got []byte
		got, err = s.Load(t.Context(), key)
		require.NoError(t, err)

		require.EqualValues(t, want, got)
	})

	// Interface is slightly ambiguous about what should happen when a file is stored at the path of an existing
	// implicit dir. Documentation says:
	// "It creates the key if it does not exist and overwrites any existing value at this key."
	// It's assumed that this will overwrite the existence of a directory at this key, deleting any files
	// that were contained within. Test exists to document this assumption.
	t.Run("StoreOverwritesExistingDir", func(t *testing.T) {
		s := cleanStorage(t)
		want := []byte("lorem ipsum dolor sit amet")

		// Store a file
		key1 := "foo/bar/file.ext"
		err := s.Store(t.Context(), key1, want)
		require.NoError(t, err)

		// Store a file at foo/bar, *overwriting* the existing implicit dir
		key2 := "foo/bar"
		err = s.Store(t.Context(), key2, want)
		require.NoError(t, err)

		// Ensure original file (child of foo/bar) is now gone
		var got []byte
		got, err = s.Load(t.Context(), key1)
		require.ErrorIs(t, err, fs.ErrNotExist)

		// Ensure new file now exists
		got, err = s.Load(t.Context(), key2)
		require.NoError(t, err)
		require.Equal(t, want, got)
	})

	t.Run("Exists", func(t *testing.T) {
		s := cleanStorage(t)
		key := "foo/bar/file.ext"

		require.False(t, s.Exists(t.Context(), key))
		require.False(t, s.Exists(t.Context(), "foo"))
		require.False(t, s.Exists(t.Context(), "foo/bar"))

		err := s.Store(t.Context(), key, []byte("lorem ipsum dolor sit amet"))
		require.NoError(t, err)

		require.True(t, s.Exists(t.Context(), key))
		require.True(t, s.Exists(t.Context(), "foo"))
		require.True(t, s.Exists(t.Context(), "foo/bar"))
	})

	t.Run("DeleteNotExist", func(t *testing.T) {
		s := cleanStorage(t)
		err := s.Delete(t.Context(), "does/not/exist.ext")

		// Note: the interface specification says
		// "The Load, Delete, List, and Stat methods should return fs.ErrNotExist if the key does not exist."
		// However, the built-in certmagic.FileStorage does not behave this way - it returns nil instead.
		require.NoError(t, err)
	})

	t.Run("StoreAndDeleteFile", func(t *testing.T) {
		s := cleanStorage(t)
		key := "foo/bar/file.ext"

		err := s.Store(t.Context(), key, []byte("lorem ipsum dolor sit amet"))
		require.NoError(t, err)

		err = s.Delete(t.Context(), key)
		require.NoError(t, err)

		exists := s.Exists(t.Context(), key)
		require.False(t, exists)
	})

	t.Run("StoreAndDeleteDir", func(t *testing.T) {
		s := cleanStorage(t)

		dirKey := "foo/bar"
		fileKey1 := dirKey + "/file1.ext"
		fileKey2 := dirKey + "/file2.ext"

		err := s.Store(t.Context(), fileKey1, []byte("lorem ipsum dolor sit amet"))
		require.NoError(t, err)
		err = s.Store(t.Context(), fileKey2, []byte("lorem ipsum dolor sit amet"))
		require.NoError(t, err)

		err = s.Delete(t.Context(), dirKey)
		require.NoError(t, err)

		// Ensure that the dir and its child files have really gone
		require.False(t, s.Exists(t.Context(), fileKey1))
		require.False(t, s.Exists(t.Context(), fileKey2))
		require.False(t, s.Exists(t.Context(), dirKey))

		_, err = s.Load(t.Context(), fileKey1)
		require.ErrorIs(t, err, fs.ErrNotExist)
		_, err = s.Load(t.Context(), fileKey2)
		require.ErrorIs(t, err, fs.ErrNotExist)
	})

	t.Run("StatNotExist", func(t *testing.T) {
		s := cleanStorage(t)
		_, err := s.Stat(t.Context(), "does/not/exist.ext")
		require.ErrorIs(t, err, fs.ErrNotExist)
	})

	t.Run("StoreAndStatFile", func(t *testing.T) {
		s := cleanStorage(t)
		key := "foo/bar/file.ext"
		value := []byte("lorem ipsum dolor sit amet")

		err := s.Store(t.Context(), key, value)
		require.NoError(t, err)

		var info certmagic.KeyInfo
		info, err = s.Stat(t.Context(), key)
		require.NoError(t, err)

		want := certmagic.KeyInfo{
			Key:        key,
			Modified:   time.Now(),
			Size:       int64(len(value)),
			IsTerminal: true,
		}

		// Manual comparison due to precision of Modified.
		// Allows for 1 min of delay+clock drift between database server and client
		require.EqualValues(t, want.Key, info.Key)
		require.EqualValues(t, want.Size, info.Size)
		require.EqualValues(t, want.IsTerminal, info.IsTerminal)
		require.WithinDuration(t, want.Modified, info.Modified, time.Minute)
	})

	t.Run("StoreAndStatDir", func(t *testing.T) {
		s := cleanStorage(t)
		dirKey := "foo/bar"
		fileKey := dirKey + "/file.ext"

		err := s.Store(t.Context(), fileKey, []byte("lorem ipsum dolor sit amet"))
		require.NoError(t, err)

		var info certmagic.KeyInfo
		info, err = s.Stat(t.Context(), dirKey)
		require.NoError(t, err)

		want := certmagic.KeyInfo{
			Key:        dirKey,
			Modified:   time.Time{},
			Size:       0,
			IsTerminal: false,
		}

		// Size of a dir is arbitrary (e.g. depends on filesystem), as is Modified.
		require.EqualValues(t, want.Key, info.Key)
		require.EqualValues(t, want.IsTerminal, info.IsTerminal)
	})

	t.Run("ListNotExist", func(t *testing.T) {
		s := cleanStorage(t)
		_, err := s.List(t.Context(), "does/not/exist", true)
		require.ErrorIs(t, err, fs.ErrNotExist)
	})

	t.Run("StoreAndListRecursive", func(t *testing.T) {
		s := cleanStorage(t)

		fileKeys := []string{
			"foo/file1.ext",
			"foo/bar/file1.ext",
			"foo/bar/file2.ext",
			"foo/bar/baz/file1.ext",
			"foo/bar/baz/file2.ext",
			"foo/bar/bar/file1.ext", // Duplicate folder name, intended to catch unintentional part collapse
		}

		for _, key := range fileKeys {
			err := s.Store(t.Context(), key, []byte("lorem ipsum dolor sit amet"))
			require.NoError(t, err)
		}

		gotKeys, err := s.List(t.Context(), "foo", true)
		require.NoError(t, err)

		// fileKeys + implicit dirs (expandPaths)
		// Should not include requested path (foo), as we are listing its descendents
		wantKeys := []string{
			"foo/file1.ext",
			"foo/bar",
			"foo/bar/file1.ext",
			"foo/bar/file2.ext",
			"foo/bar/baz",
			"foo/bar/baz/file1.ext",
			"foo/bar/baz/file2.ext",
			"foo/bar/bar",
			"foo/bar/bar/file1.ext",
		}

		require.ElementsMatch(t, wantKeys, gotKeys)
	})

	t.Run("StoreAndListNonRecursive", func(t *testing.T) {
		s := cleanStorage(t)

		fileKeys := []string{
			"foo/file1.ext",
			"foo/bar/file1.ext",
			"foo/bar/file2.ext",
			"foo/bar/baz/file1.ext",
			"foo/bar/baz/file2.ext",
			"foo/bar/bar/file1.ext",
		}

		for _, key := range fileKeys {
			err := s.Store(t.Context(), key, []byte("lorem ipsum dolor sit amet"))
			require.NoError(t, err)
		}

		gotKeys, err := s.List(t.Context(), "foo", false)
		require.NoError(t, err)

		// Children of "foo" only, in alphabetical order
		// Implicit dir "foo/bar" should be returned
		wantKeys := []string{
			"foo/bar",
			"foo/file1.ext",
		}
		require.ElementsMatch(t, wantKeys, gotKeys)
	})

	// Ensures that list "" path returns all root-level items, which is the assumed behaviour.
	// This is not documented - test added to document this assumption.
	t.Run("StoreAndListRoot", func(t *testing.T) {
		s := cleanStorage(t)

		fileKeys := []string{
			"foo/file1.ext",
			"foo/bar/file1.ext",
		}

		for _, key := range fileKeys {
			err := s.Store(t.Context(), key, []byte("lorem ipsum dolor sit amet"))
			require.NoError(t, err)
		}

		gotKeys, err := s.List(t.Context(), "", false)
		require.NoError(t, err)

		wantKeys := []string{
			"foo",
		}

		require.EqualValues(t, wantKeys, gotKeys)
	})

}

func TestExpandPaths(t *testing.T) {
	got := expandPaths([]string{
		"foo/file1.ext",
		"foo/bar/file1.ext",
		"foo/bar/file2.ext",
		"foo/bar/baz/file1.ext",
		"foo/bar/baz/file2.ext",
		"foo/bar/bar/file1.ext",
	})

	want := []string{
		"foo",
		"foo/file1.ext",
		"foo/bar",
		"foo/bar/file1.ext",
		"foo/bar/file2.ext",
		"foo/bar/baz",
		"foo/bar/baz/file1.ext",
		"foo/bar/baz/file2.ext",
		"foo/bar/bar",
		"foo/bar/bar/file1.ext",
	}

	// ElementsMatch because results will be in arbitrary order.
	require.ElementsMatch(t, want, got)
}

func TestStorage(t *testing.T) {
	testStorage(t, newCleanStorage)
}

// Ensures the test suite matches the behaviour of built-in certmagic.FileStorage, which is assumed to be well tested
// -- at least, in the real world.
//
// Note: "TestFileStorage/StoreOverwritesExistingDir" will fail with the following error:
//
//	failed to rename "/tmp/4215272940/foo/4006762143" to "/tmp/4215272940/foo/bar": rename
//	/tmp/4215272940/foo/4006762143 /tmp/4215272940/foo/bar: file exists
//
// This appears to be a bug or inconsistency with its interface definition.
// Leaving this failing test in place for now.
func TestFileStorage(t *testing.T) {
	testStorage(t, func(t testing.TB) certmagic.Storage {
		path, err := os.MkdirTemp("", "")
		require.NoError(t, err)
		return &certmagic.FileStorage{Path: path}
	})
}

func newCleanStorage(t testing.TB) certmagic.Storage {
	pool := newTestPool(t)
	s := NewStorage(pool)

	// Reset test database
	_, err := pool.Exec(t.Context(), `DROP TABLE IF EXISTS certmagic_data`)
	require.NoError(t, err)

	err = s.Migrate(t.Context())
	require.NoError(t, err)

	return s
}

func newTestPool(t testing.TB, tracers ...pgx.QueryTracer) *pgxpool.Pool {
	t.Helper()
	connString := os.Getenv("TEST_DATABASE_URL")
	if connString == "" {
		t.Skip("TEST_DATABASE_URL not set, skipping test")
	}
	cfg, err := pgxpool.ParseConfig(connString)
	require.NoError(t, err)
	if len(tracers) > 0 {
		require.Len(t, tracers, 1)
		cfg.ConnConfig.Tracer = tracers[0]
	}
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	require.NoError(t, err)
	return pool
}
