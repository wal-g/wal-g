package pgbackrest

import (
	"compress/gzip"
	"compress/zlib"
	"context"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/wal-g/wal-g/pkg/storages/storage"
	"gopkg.in/ini.v1"
)

var fullLabel = regexp.MustCompile(`^[0-9]{8}-[0-9]{6}F$`)

type member struct {
	name      string
	Size      *int64 `json:"size"`
	Stored    *int64 `json:"repo-size"`
	ID        uint64 `json:"bni"`
	Offset    int64  `json:"bno"`
	Checksum  string `json:"checksum"`
	Mode      string `json:"mode"`
	Reference string `json:"reference"`
	Block     uint64 `json:"bi"`
}

func localName(key string) (string, error) {
	name, ok := strings.CutPrefix(key, "pg_data/")
	if !ok || name == "" || name == "." || name == ".." || strings.HasPrefix(name, "../") || path.IsAbs(name) || path.Clean(name) != name {
		return "", fmt.Errorf("unsupported manifest path %q", key)
	}
	return name, nil
}

// RestoreFull restores a single stanza, not a distributed recovery point.
// The new directory belongs exclusively to this restore; do not start a failed restore.
func RestoreFull(ctx context.Context, repo storage.Folder, stanza, label, dest string) error {
	if !fullLabel.MatchString(label) {
		return fmt.Errorf("expected an explicit full backup label, got %q", label)
	}
	folder := repo.GetSubFolder(BackupPath).GetSubFolder(stanza).GetSubFolder(label)
	r, err := folder.ReadObject(ctx, BackupManifestIni)
	if err != nil {
		return err
	}
	defer r.Close()
	m, err := ini.LoadSources(ini.LoadOptions{IgnoreInlineComment: true}, r)
	if err != nil {
		return err
	}
	b := m.Section("backup")
	if m.Section("backrest").Key("backrest-format").String() != "5" || b.Key("backup-label").String() != label || b.Key("backup-type").String() != "full" {
		return fmt.Errorf("expected a format-5 full manifest for %s", label)
	}
	if b.Key("backup-block-incr").MustBool(false) || len(m.Section("target:link").Keys()) != 0 || len(m.Section("backup:target").Keys()) != 1 || !m.Section("backup:target").HasKey("pg_data") {
		return fmt.Errorf("block incremental backups, tablespaces and links are not supported")
	}
	if m.Section("backup:option").Key("option-compress-type").String() != "gz" {
		return fmt.Errorf("expected gzip compression")
	}
	bundled := b.Key("backup-bundle").MustBool(false)
	raw := b.Key("backup-bundle-raw").MustBool(false)
	files := m.Section("target:file")
	if !files.HasKey("pg_data/global/pg_control") || !files.HasKey("pg_data/PG_VERSION") {
		return fmt.Errorf("incomplete manifest: missing control file or PG_VERSION")
	}
	groups := make(map[uint64][]member)
	for _, k := range files.Keys() {
		name, err := localName(k.Name())
		if err != nil {
			return err
		}
		f := member{name: name}
		if err := json.Unmarshal([]byte(k.String()), &f); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		if f.Size == nil || *f.Size < 0 || f.Offset < 0 || f.Reference != "" || f.Block != 0 || (f.ID != 0 && !bundled) || (*f.Size > 0 && len(f.Checksum) != 40) {
			return fmt.Errorf("invalid or unsupported file entry %s", name)
		}
		if f.Stored == nil {
			f.Stored = f.Size
		}
		if *f.Stored < 0 {
			return fmt.Errorf("invalid stored length for %s", name)
		}
		if f.Mode == "" {
			f.Mode = m.Section("target:file:default").Key("mode").String()
		}
		groups[f.ID] = append(groups[f.ID], f)
	}
	if err := os.Mkdir(dest, 0700); err != nil {
		return fmt.Errorf("create new data directory: %w", err)
	}
	root, err := os.OpenRoot(dest)
	if err != nil {
		return err
	}
	defer root.Close()
	for _, k := range m.Section("target:path").Keys() {
		if k.Name() == "pg_data" {
			continue
		}
		name, err := localName(k.Name())
		if err != nil {
			return err
		}
		if err := root.MkdirAll(name, 0700); err != nil {
			return err
		}
	}
	for id, group := range groups {
		if id == 0 {
			for _, f := range group {
				if bundled && *f.Size == 0 {
					err = writeMember(root, f, strings.NewReader(""))
				} else {
					var src io.ReadCloser
					src, err = folder.ReadObject(ctx, "pg_data/"+f.name+".gz")
					if err == nil {
						err = unpack(root, f, src, false)
						src.Close()
					}
				}
				if err != nil {
					return fmt.Errorf("%s: %w", f.name, err)
				}
			}
		} else {
			src, err := folder.ReadObject(ctx, fmt.Sprintf("bundle/%d", id))
			if err != nil {
				return err
			}
			err = unpackBundle(root, group, src, raw)
			src.Close()
			if err != nil {
				return fmt.Errorf("bundle %d: %w", id, err)
			}
		}
	}
	return nil
}

// Read each bundle once in offset order. pgBackRest's "raw" gzip members
// omit the gzip wrapper but still carry a zlib header and trailer.
func unpackBundle(root *os.Root, group []member, src io.Reader, raw bool) error {
	sort.Slice(group, func(i, j int) bool { return group[i].Offset < group[j].Offset })
	var pos int64
	for _, f := range group {
		if f.Offset < pos {
			return fmt.Errorf("overlapping member %s", f.name)
		}
		if _, err := io.CopyN(io.Discard, src, f.Offset-pos); err != nil {
			return err
		}
		part := &io.LimitedReader{R: src, N: *f.Stored}
		if err := unpack(root, f, part, raw); err != nil {
			return fmt.Errorf("%s: %w", f.name, err)
		}
		if part.N != 0 {
			return fmt.Errorf("wrong stored length for %s", f.name)
		}
		pos = f.Offset + *f.Stored
	}
	return nil
}

func unpack(root *os.Root, f member, src io.Reader, raw bool) error {
	var decoded io.ReadCloser
	var err error
	if raw {
		decoded, err = zlib.NewReader(src)
	} else {
		decoded, err = gzip.NewReader(src)
	}
	if err != nil {
		return err
	}
	defer decoded.Close()
	return writeMember(root, f, decoded)
}

func writeMember(root *os.Root, f member, src io.Reader) error {
	mode, err := strconv.ParseUint(f.Mode, 8, 9)
	if err != nil {
		return err
	}
	out, err := root.OpenFile(f.name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, os.FileMode(mode))
	if err != nil {
		return err
	}
	h := sha1.New() // pgBackRest's manifest checksum
	n, err := io.Copy(io.MultiWriter(out, h), src)
	if closeErr := out.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if n != *f.Size || (n != 0 && hex.EncodeToString(h.Sum(nil)) != f.Checksum) {
		return fmt.Errorf("size or checksum mismatch")
	}
	return nil
}
