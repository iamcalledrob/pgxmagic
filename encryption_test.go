package pgxmagic

import (
	"github.com/caddyserver/certmagic"
	"github.com/stretchr/testify/require"
	"testing"
)

func TestAES256Encrypter(t *testing.T) {
	e := NewAES256Encrypter("hello world")

	// Ensures data is intact when encrypted and decrypted
	t.Run("Normal", func(t *testing.T) {
		want := []byte("lorem ipsum dolor sit amet")
		encrypted := e.Encrypt(want)
		require.NotEqual(t, encrypted, want)

		got, err := e.Decrypt(encrypted)
		require.NoError(t, err)
		require.EqualValues(t, want, got)
	})

	// Ensures no failure when a zero-length slice is passed in
	t.Run("Empty", func(t *testing.T) {
		want := []byte{}
		encrypted := e.Encrypt(want)
		require.NotEqual(t, encrypted, want)

		got, err := e.Decrypt(encrypted)
		require.NoError(t, err)
		require.EqualValues(t, want, got)
	})
}

func TestEncryptedStorage(t *testing.T) {
	testStorage(t, func(t testing.TB) certmagic.Storage {
		raw := newCleanStorage(t)
		return NewEncryptedStorage(raw, NewAES256Encrypter("hello world"))
	})
}
