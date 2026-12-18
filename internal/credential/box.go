// Package credential protects persisted data. Keys are independent of rotating TLS keys.
package credential

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
)

// Box encrypts stored values with AES-GCM and context-specific associated data.
type Box struct{ cipher cipher.AEAD }

// ErrAuthentication indicates that a stored value could not be authenticated.
var ErrAuthentication = errors.New("CREDENTIAL_INVALID: check encryption key and encrypted storage")

// Seal encrypts value and binds it to its storage context.
func (b *Box) Seal(context string, value []byte) []byte {
	return b.cipher.Seal(nil, nil, value, []byte("xdts/v1/"+context))
}

// Open authenticates the storage context and decrypts data.
func (b *Box) Open(context string, data []byte) ([]byte, error) {
	plain, err := b.cipher.Open(nil, nil, data, []byte("xdts/v1/"+context))
	if err != nil {
		return nil, ErrAuthentication
	}
	return plain, nil
}

// Local opens a 32-byte file or creates one with exclusive access. A key named
// explicitly by the operator must already exist, so a typo cannot start a cluster.
func Local(path, fallback string) (*Box, error) {
	create := path == ""
	if create {
		path = fallback
	}
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) && create {
		if err = os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			return nil, err
		}
		f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			return nil, err
		}
		var key [32]byte
		rand.Read(key[:])
		_, err = f.Write(key[:])
		if err == nil {
			err = f.Sync()
		}
		if err = errors.Join(err, f.Close()); err != nil {
			return nil, err
		}
		info, err = os.Lstat(path)
	}
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() != 32 || runtime.GOOS != "windows" && info.Mode().Perm()&0077 != 0 {
		return nil, errors.New("credential key must be a private regular 32-byte file")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var key [32]byte
	if _, err = io.ReadFull(f, key[:]); err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(key[:])
	clear(key[:])
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, err
	}
	return &Box{cipher: aead}, nil
}
