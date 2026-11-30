package openpgp

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/ProtonMail/go-crypto/openpgp"
	"github.com/ProtonMail/go-crypto/openpgp/armor"
	"github.com/ProtonMail/go-crypto/openpgp/packet"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
)

func TestUploadKeyCache(t *testing.T) {
	data, err := os.ReadFile(PrivateKeyFilePath)
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), "key.asc")
	require.NoError(t, os.WriteFile(path, data, 0600))
	var cache UploadKeyCache
	load := func() *Crypter {
		crypter, err := cache.ForUpload(CrypterFromKeyPath(path, noPassphrase))
		require.NoError(t, err)
		return crypter.(*Crypter)
	}
	first := load()
	require.Nil(t, first.PubKey[0].PrivateKey)
	for _, subkey := range first.PubKey[0].Subkeys {
		require.Nil(t, subkey.PrivateKey)
	}
	require.Same(t, first.PubKey[0], load().PubKey[0])

	require.NoError(t, os.Remove(path))
	_, err = cache.ForUpload(CrypterFromKeyPath(path, noPassphrase))
	require.ErrorIs(t, err, os.ErrNotExist)
	require.NoError(t, os.WriteFile(path, []byte("invalid key"), 0600))
	_, err = cache.ForUpload(CrypterFromKeyPath(path, noPassphrase))
	require.ErrorContains(t, err, "parse OpenPGP upload key")

	entity, err := openpgp.NewEntity("Rotation test", "", "rotation@example.org",
		&packet.Config{Algorithm: packet.PubKeyAlgoEdDSA})
	require.NoError(t, err)
	var publicKey bytes.Buffer
	armorWriter, err := armor.Encode(&publicKey, openpgp.PublicKeyType, nil)
	require.NoError(t, err)
	require.NoError(t, entity.Serialize(armorWriter))
	require.NoError(t, armorWriter.Close())
	next := path + ".new"
	require.NoError(t, os.WriteFile(next, publicKey.Bytes(), 0600))
	require.NoError(t, os.Rename(next, path))
	rotated := load()
	require.NotEqual(t, first.PubKey[0].PrimaryKey.KeyId, rotated.PubKey[0].PrimaryKey.KeyId)
	require.Equal(t, entity.PrimaryKey.KeyId, rotated.PubKey[0].PrimaryKey.KeyId)

	const plain = "WAL payload"
	var jobs errgroup.Group
	for range 8 {
		jobs.Go(func() error {
			crypter, err := cache.ForUpload(CrypterFromKeyPath(path, noPassphrase))
			if err != nil {
				return err
			}
			if crypter.(*Crypter).PubKey[0] != rotated.PubKey[0] {
				return fmt.Errorf("did not reuse rotated key")
			}
			var encrypted bytes.Buffer
			writer, err := crypter.Encrypt(t.Context(), &encrypted)
			if err != nil {
				return err
			}
			if _, err = io.WriteString(writer, plain); err != nil {
				return err
			}
			if err = writer.Close(); err != nil {
				return err
			}
			msg, err := openpgp.ReadMessage(&encrypted, openpgp.EntityList{entity}, nil, nil)
			if err != nil {
				return err
			}
			payload, err := io.ReadAll(msg.UnverifiedBody)
			if err == nil && string(payload) != plain {
				return fmt.Errorf("decrypted payload differs")
			}
			return err
		})
	}
	require.NoError(t, jobs.Wait())
}
