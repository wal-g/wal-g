package postgres

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

const initForkSuffix = "_init"

// unloggedCandidateRegexp matches the main, fsm and vm forks of a relation, with their extra segments,
// inside a database directory. The first group is the relfilenode. Init forks and temporary relations do not match.
// Greenplum and Cloudberry name the version directory of a tablespace GPDB_*.
var unloggedCandidateRegexp = regexp.MustCompile(
	`^(?:base|pg_tblspc/\d+/(?:PG|GPDB)_[^/]+)/\d+/(\d+)(?:_(?:fsm|vm))?(?:\.\d+)?$`)

// isUnloggedRelationFile tells whether the file holds data of an unlogged relation, i.e. whether the relation has
// an init fork. PostgreSQL deletes such files when recovery starts and recreates the main fork from the init fork
// when it ends, so there is no point in storing them. pg_basebackup applies the same rule.
//
// relPath is the path of the file relative to the data directory, path is its location on disk.
func isUnloggedRelationFile(relPath, path string) bool {
	match := unloggedCandidateRegexp.FindStringSubmatch(strings.TrimPrefix(relPath, "/"))
	if match == nil {
		return false
	}
	// If the init fork can't be examined, store the file as if the relation was a permanent one.
	_, err := os.Lstat(filepath.Join(filepath.Dir(path), match[1]+initForkSuffix))
	return err == nil
}
