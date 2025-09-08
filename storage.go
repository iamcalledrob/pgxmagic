package pgxmagic

import (
	"context"
	"errors"
	"fmt"
	"github.com/caddyserver/certmagic"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgxutil"
	"io/fs"
	"slices"
	"strings"
	"time"
)

type Storage struct {
	pool   *pgxpool.Pool
	locker *Locker
}

func NewStorage(pool *pgxpool.Pool) *Storage {
	return &Storage{pool: pool, locker: NewLocker(pool)}
}

// Migrate can be manually invoked to ensure the certmagic_data table exists. It is not invoked automatically
// to allow for table setup to be part of whatever existing migration system you might have.
// Idempotent, so can be run as part of initialization.
//
// Table structure matches that of travisjeffery/certmagic-sqlstorage and yroc92/postgres-storage
func (s *Storage) Migrate(ctx context.Context) error {
	// Index on 'key' for LIKE lookups should not be necessary, as the primary key btree index should suffice
	sql := `
		CREATE TABLE IF NOT EXISTS certmagic_data (
			key TEXT PRIMARY KEY,
			value bytea,
			modified timestamptz DEFAULT NOW()
		);
	`
	_, err := s.pool.Exec(ctx, sql)
	return err
}

func (s *Storage) Lock(ctx context.Context, name string) error {
	return s.locker.Lock(ctx, name)
}

func (s *Storage) Unlock(ctx context.Context, name string) error {
	return s.locker.Unlock(ctx, name)
}

// Store "Uses exact key match because "Keys passed into Load and Store always have "file" semantics"
func (s *Storage) Store(ctx context.Context, key string, value []byte) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		// Delete will delete any existing file, *or the children of any existing implicit directory at this key*,
		// since Store should overwrite "key".
		err := s.delete(ctx, key, tx)
		if errors.Is(err, fs.ErrNotExist) {
			err = nil
		}
		if err != nil {
			return fmt.Errorf("deleting existing: %w", err)
		}

		// Due to delete above, no ON CONFLICT needed.
		sql := `INSERT INTO certmagic_data (key, value) VALUES ($1, $2)`
		_, err = tx.Exec(ctx, sql, key, value)
		return err
	})

}

// Load  "Uses exact key match because "Keys passed into Load and Store always have "file" semantics"
func (s *Storage) Load(ctx context.Context, key string) ([]byte, error) {
	var value []byte
	sql := `SELECT value FROM certmagic_data WHERE key = $1`
	err := s.pool.QueryRow(ctx, sql, key).Scan(&value)
	if errors.Is(err, pgx.ErrNoRows) {
		// "The Load, Delete, List, and Stat methods should return fs.ErrNotExist if the key does not exist."
		return nil, fs.ErrNotExist
	}
	return value, err
}

// Delete "deletes the named key. If the name is a directory (i.e. prefix of other keys), all keys prefixed by this
// key should be deleted. An error should be returned only if the key still exists when the method returns."
func (s *Storage) Delete(ctx context.Context, key string) error {
	err := s.delete(ctx, key, s.pool)

	// To match behaviour of certmagic.FileStorage.
	// This *does not* match the interface definition, which says:
	// "The Load, Delete, List, and Stat methods should return fs.ErrNotExist if the key does not exist.
	if errors.Is(err, fs.ErrNotExist) {
		err = nil
	}

	return err
}

func (s *Storage) delete(ctx context.Context, key string, db pgxutil.Execer) error {
	sql := `DELETE FROM certmagic_data WHERE key = $1 OR key LIKE $1 || '/%'`
	res, err := db.Exec(ctx, sql, key)
	if err != nil {
		return err
	}
	if res.RowsAffected() == 0 {
		// "The Load, Delete, List, and Stat methods should return fs.ErrNotExist if the key does not exist."
		return fs.ErrNotExist
	}
	return nil
}

// Exists "returns true if the key exists either as a directory (prefix to other keys) or a file,
// and there was no error checking."
func (s *Storage) Exists(ctx context.Context, key string) bool {
	var exists bool
	sql := `SELECT EXISTS (SELECT 1 FROM certmagic_data WHERE key = $1 OR key LIKE $1 || '/%' LIMIT 1)`
	err := s.pool.QueryRow(ctx, sql, key).Scan(&exists)
	if err != nil {
		return false
	}
	return exists
}

// List returns all keys in the given path.
// If recursive is true, non-terminal keys will be enumerated (i.e. "directories" should be walked); otherwise,
// only keys prefixed exactly by prefix will be listed.
func (s *Storage) List(ctx context.Context, path string, recursive bool) ([]string, error) {
	var rows pgx.Rows
	var err error
	if path == "" {
		// Assumption: listing "" should list all
		rows, err = s.pool.Query(ctx, "SELECT key FROM certmagic_data")
	} else {
		rows, err = s.pool.Query(ctx, "SELECT key FROM certmagic_data WHERE key LIKE $1 || '/%'", path)

	}
	if err != nil {
		return nil, fmt.Errorf("executing query: %w", err)
	}

	// Files will contain absolute paths that start with 'path'
	// Easier to fetch the whole tree and filter here rather than writing a more complex, harder-to-index query.
	// This is based on the assumption that the number of stored items will max out at hundreds or thousands
	var files []string
	files, err = pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("collecting rows: %w", err)
	}

	// "The Load, Delete, List, and Stat methods should return fs.ErrNotExist if the key does not exist."
	if len(files) == 0 {
		return nil, fs.ErrNotExist
	}

	// Extracted out for easier testing
	files = buildListResults(files, path, recursive)
	return files, nil
}

func (s *Storage) Stat(ctx context.Context, key string) (certmagic.KeyInfo, error) {
	var gotKey string
	var size int64
	var modified time.Time
	sql := `SELECT key, length(value), modified FROM certmagic_data WHERE key = $1 OR key LIKE $1 || '/%' LIMIT 1`
	err := s.pool.QueryRow(ctx, sql, key).Scan(&gotKey, &size, &modified)
	if errors.Is(err, pgx.ErrNoRows) {
		return certmagic.KeyInfo{}, fs.ErrNotExist
	}
	if err != nil {
		return certmagic.KeyInfo{}, err
	}

	// Exact key match: is a file
	if gotKey == key {
		return certmagic.KeyInfo{
			Key:        key,
			Modified:   modified,
			Size:       size,
			IsTerminal: true,
		}, nil
	}

	// Match only with "<KEY>/" prefix: key is an implicit dir
	return certmagic.KeyInfo{
		Key:        key,
		IsTerminal: false,
	}, nil
}

// Takes a slice of absolute "/" separated file paths and:
// 1. Fills in implicit ancestor directories to make the results walkable, then
// 2. Strips nested results if results should not be recursive
func buildListResults(files []string, path string, recursive bool) []string {
	files = slices.Clone(files)

	var pathPrefix string
	if path != "" {
		pathPrefix = path + "/"
	}

	// Convert files to be path-relative so only files descending from 'path' are expanded below.
	for i, v := range files {
		files[i] = strings.TrimPrefix(v, pathPrefix)
	}

	// Directories are implicit, add in ancestor directories
	files = expandPaths(files)

	// Filter out nested results if not recursive.
	// This must be done *after* expanding paths to ensure implicit child "directories" get created that would
	// allow walking towards more deeply nested files.
	if !recursive {
		files = slices.DeleteFunc(files, func(s string) bool {
			return strings.Contains(s, "/")
		})
	}

	// Sort into a sane order.
	// May be unnecessary, but makes results easier to reason about.
	slices.SortFunc(files, pathsSortFunc)

	// Make paths absolute again
	for i, v := range files {
		files[i] = pathPrefix + v
	}

	return files
}

// expandPaths takes a slice of paths and returns a slice that includes all ancestor directories
// Order of returned slice is random.
// e.g. {"foo/bar/baz.jpg", "hello/world.png"}
// -> {"foo", "foo/bar", "foo/bar/baz.jpg", "hello", "hello/world.png"}
func expandPaths(paths []string) []string {
	set := make(map[string]struct{})

	for _, path := range paths {
		parts := strings.Split(path, "/")
		for i := 1; i <= len(parts); i++ {
			ancestor := strings.Join(parts[:i], "/")
			set[ancestor] = struct{}{}
		}
	}

	// Convert map keys to slice
	result := make([]string, 0, len(set))
	for p := range set {
		result = append(result, p)
	}

	return result
}

// sorts a slice of "/" separated paths in natural hierarchical, alphabetical order
// i.e. similar what you'd get from "find"
func pathsSortFunc(a, b string) int {
	aParts := strings.Split(a, "/")
	bParts := strings.Split(b, "/")

	// If any ancestor part differs, compare them alphabetically
	for i := 0; i < min(len(aParts), len(bParts)); i++ {
		if aParts[i] != bParts[i] {
			return strings.Compare(aParts[i], bParts[i])
		}
	}

	// Otherwise shorter paths get sorted first
	return len(aParts) - len(bParts)
}

var _ certmagic.Storage = (*Storage)(nil)
