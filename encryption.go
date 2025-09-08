package pgxmagic

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"github.com/caddyserver/certmagic"
	"io"
)

type EncryptedStorage struct {
	certmagic.Storage
	encrypter Encrypter
}

func NewEncryptedStorage(source certmagic.Storage, encrypter Encrypter) *EncryptedStorage {
	return &EncryptedStorage{Storage: source, encrypter: encrypter}
}

func (e *EncryptedStorage) Store(ctx context.Context, key string, value []byte) error {
	return e.Storage.Store(ctx, key, e.encrypter.Encrypt(value))
}

func (e *EncryptedStorage) Load(ctx context.Context, key string) ([]byte, error) {
	encrypted, err := e.Storage.Load(ctx, key)
	if err != nil {
		return nil, err
	}

	var plain []byte
	plain, err = e.encrypter.Decrypt(encrypted)
	if err != nil {
		return nil, fmt.Errorf("decrypting: %w", err)
	}

	return plain, nil
}

func (e *EncryptedStorage) Stat(ctx context.Context, key string) (certmagic.KeyInfo, error) {
	info, err := e.Storage.Stat(ctx, key)
	if err != nil {
		return certmagic.KeyInfo{}, err
	}

	// Is a directory
	if !info.IsTerminal {
		return info, nil
	}

	// Is a file: fetch plain value to get correct size.
	// Size in original KeyInfo will reflect encrypted data.
	var plain []byte
	plain, err = e.Load(ctx, key)
	if err != nil {
		return certmagic.KeyInfo{}, fmt.Errorf("loading value: %w", err)
	}
	info.Size = int64(len(plain))
	return info, nil
}

var _ certmagic.Storage = (*EncryptedStorage)(nil)

type Encrypter interface {
	Encrypt([]byte) []byte
	Decrypt([]byte) ([]byte, error)
}

type AES256Encrypter struct {
	block cipher.Block
}

// NewAES256Encrypter returns an Encrypter that uses AES-256.
// If "key" is not 32 bytes, it is hashed into a 32 byte value using sha256.
func NewAES256Encrypter(key string) *AES256Encrypter {
	if len(key) != 32 {
		hash := sha256.Sum256([]byte(key))
		key = string(hash[:])
	}

	block, _ := aes.NewCipher([]byte(key)[:])
	return &AES256Encrypter{block: block}
}

func (e *AES256Encrypter) Encrypt(src []byte) []byte {
	iv := make([]byte, aes.BlockSize)
	_, _ = io.ReadFull(rand.Reader, iv)

	ciphertext := make([]byte, len(iv)+len(src))
	copy(ciphertext, iv)

	cipher.NewCTR(e.block, iv).XORKeyStream(ciphertext[len(iv):], src)
	return ciphertext
}

func (e *AES256Encrypter) Decrypt(src []byte) ([]byte, error) {
	if len(src) < aes.BlockSize {
		return nil, fmt.Errorf("src data too short")
	}

	iv := src[:aes.BlockSize]
	encrypted := src[aes.BlockSize:]

	plain := make([]byte, len(encrypted))
	cipher.NewCTR(e.block, iv).XORKeyStream(plain, encrypted)
	return plain, nil
}
