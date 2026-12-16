package openpgp

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"os"
	"sync"

	"github.com/ProtonMail/go-crypto/openpgp"
	"github.com/wal-g/wal-g/internal/crypto"
)

// UploadKeyCache keeps the parsed public keys of the last file used to encrypt
// an upload. It holds no decryption keys. Each upload still reads the key file
// and creates its own encryption writer.
type UploadKeyCache struct {
	mu     sync.Mutex
	digest [sha256.Size]byte
	keys   openpgp.EntityList
}

// ForUpload configures a freshly constructed crypter with the cached public
// keys. Other crypters are returned unchanged.
func (c *UploadKeyCache) ForUpload(crypter crypto.Crypter) (crypto.Crypter, error) {
	pgp, ok := crypter.(*Crypter)
	if !ok || !pgp.IsUseArmoredKeyPath {
		return crypter, nil
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	data, err := os.ReadFile(pgp.ArmoredKeyPath)
	if err != nil {
		return nil, fmt.Errorf("read OpenPGP upload key: %w", err)
	}
	digest := sha256.Sum256(data)
	if c.keys == nil || c.digest != digest {
		keys, err := openpgp.ReadArmoredKeyRing(bytes.NewReader(data))
		if err != nil {
			return nil, fmt.Errorf("parse OpenPGP upload key: %w", err)
		}
		// The public packet can point into the private packet. Copy it so
		// retaining the public key does not retain the private packet.
		for _, key := range keys {
			if key.PrivateKey != nil {
				publicKey := *key.PrimaryKey
				key.PrimaryKey = &publicKey
				key.PrivateKey = nil
			}
			for i := range key.Subkeys {
				subkey := &key.Subkeys[i]
				if subkey.PrivateKey != nil {
					publicKey := *subkey.PublicKey
					subkey.PublicKey = &publicKey
					subkey.PrivateKey = nil
				}
			}
		}
		c.digest, c.keys = digest, keys
	}
	// This is a fresh crypter. Existing writers can keep using the previous
	// immutable key list even after the cache refreshes.
	pgp.PubKey = c.keys
	return pgp, nil
}
