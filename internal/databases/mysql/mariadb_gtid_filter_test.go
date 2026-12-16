package mysql

import (
	"testing"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestMariaDBGTIDFilter_IsValid tests the isValid() method with various configurations
func TestMariaDBGTIDFilter_IsValid(t *testing.T) {
	tests := []struct {
		name   string
		filter mariadbGtidFilter
		want   bool
	}{
		{
			name: "Valid MariaDB filter",
			filter: mariadbGtidFilter{
				binlogsFolder: "/var/lib/mysql",
				flavor:        mysql.MariaDBFlavor,
			},
			want: true,
		},
		{
			name: "Invalid - MySQL flavor should not be valid for MariaDB filter",
			filter: mariadbGtidFilter{
				binlogsFolder: "/var/lib/mysql",
				flavor:        mysql.MySQLFlavor,
			},
			want: false,
		},
		{
			name: "Invalid - empty flavor",
			filter: mariadbGtidFilter{
				binlogsFolder: "/var/lib/mysql",
				flavor:        "",
			},
			want: false,
		},
		{
			name: "Invalid - unknown flavor",
			filter: mariadbGtidFilter{
				binlogsFolder: "/var/lib/mysql",
				flavor:        "PostgreSQL",
			},
			want: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := tt.filter.isValid()
			assert.Equal(t, tt.want, got, "isValid() returned unexpected result")
		})
	}
}

// TestMariaDBGTIDParsing tests parsing of MariaDB GTID format
func TestMariaDBGTIDParsing(t *testing.T) {
	tests := []struct {
		name    string
		gtidStr string
		wantErr bool
	}{
		{
			name:    "Valid simple GTID",
			gtidStr: "0-1-1011",
			wantErr: false,
		},
		{
			name:    "Valid GTID with different domain",
			gtidStr: "1-2-500",
			wantErr: false,
		},
		{
			name:    "Valid GTID with large sequence",
			gtidStr: "0-1-999999",
			wantErr: false,
		},
		{
			name:    "Valid multi-domain GTID set",
			gtidStr: "0-1-100,1-2-50",
			wantErr: false,
		},
		{
			name:    "Empty GTID (should be valid as empty set)",
			gtidStr: "",
			wantErr: false,
		},
		{
			name:    "Invalid format - MySQL UUID style",
			gtidStr: "3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gtidSet, err := mysql.ParseMariadbGTIDSet(tt.gtidStr)

			if tt.wantErr {
				assert.Error(t, err, "Expected error but got none")
			} else {
				assert.NoError(t, err, "Unexpected error")
				if tt.gtidStr != "" {
					assert.NotNil(t, gtidSet, "GTID set should not be nil")
					assert.Equal(t, tt.gtidStr, gtidSet.String(), "GTID string representation doesn't match")
				}
			}
		})
	}
}

// TestMariaDBGTIDContain tests the Contain() operation for MariaDB GTID sets
func TestMariaDBGTIDContain(t *testing.T) {
	tests := []struct {
		name     string
		set1     string // The larger/containing set
		set2     string // The smaller/contained set
		expected bool   // Should set1 contain set2?
	}{
		{
			name:     "Simple containment - higher sequence contains lower",
			set1:     "0-1-100",
			set2:     "0-1-50",
			expected: true,
		},
		{
			name:     "Simple non-containment - lower sequence doesn't contain higher",
			set1:     "0-1-50",
			set2:     "0-1-100",
			expected: false,
		},
		{
			name:     "Equal sets should contain each other",
			set1:     "0-1-100",
			set2:     "0-1-100",
			expected: true,
		},
		{
			name:     "Multi-domain - all domains present",
			set1:     "0-1-100,1-2-50",
			set2:     "0-1-50,1-2-25",
			expected: true,
		},
		{
			name:     "Multi-domain - missing domain",
			set1:     "0-1-100",
			set2:     "0-1-50,1-2-25",
			expected: false,
		},
		{
			name:     "Empty set is contained by any set",
			set1:     "0-1-100",
			set2:     "",
			expected: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			set1, err := mysql.ParseMariadbGTIDSet(tt.set1)
			assert.NoError(t, err, "Failed to parse set1")

			var set2 mysql.GTIDSet
			if tt.set2 == "" {
				// Create an empty MariaDB GTID set
				set2, err = mysql.ParseMariadbGTIDSet("")
			} else {
				set2, err = mysql.ParseMariadbGTIDSet(tt.set2)
			}
			assert.NoError(t, err, "Failed to parse set2")

			result := set1.Contain(set2)
			assert.Equal(t, tt.expected, result,
				"Contain check failed: set1=%s, set2=%s", tt.set1, tt.set2)
		})
	}
}

// TestMariaDBGTIDClone tests the Clone() operation
func TestMariaDBGTIDClone(t *testing.T) {
	original, err := mysql.ParseMariadbGTIDSet("0-1-100,1-2-50")
	assert.NoError(t, err)

	cloned := original.Clone()
	assert.NotNil(t, cloned)

	// Should be equal
	assert.Equal(t, original.String(), cloned.String())

	// Should be different objects (not same pointer)
	assert.NotSame(t, original, cloned)
}

// TestMariaDBAddBinlogMetadata updates checkpoints without requiring the current header.
func TestMariaDBAddBinlogMetadata(t *testing.T) {
	tests := []struct {
		name     string
		base     string
		add      string
		expected string
	}{
		{
			name:     "Add higher sequence in same domain",
			base:     "0-1-50",
			add:      "0-1-100",
			expected: "0-1-100", // Should update to higher sequence
		},
		{
			name:     "Add new domain",
			base:     "0-1-100",
			add:      "1-2-50",
			expected: "0-1-100,1-2-50",
		},
		{
			name:     "Add to empty set",
			base:     "",
			add:      "1-2-100",
			expected: "1-2-100",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			archiveHelper := newMariaDBBinlogArchiveHelper(BinlogSentinelDto{GTIDArchived: tt.base})
			binlog := &BinlogMetadata{BinlogName: binlog1}
			emptyPosition, err := mysql.ParseMariadbGTIDSet("")
			require.NoError(t, err)
			nextPosition, err := mysql.ParseMariadbGTIDSet(tt.add)
			require.NoError(t, err)

			// An empty successor preserves the checkpoint, including an initially empty one.
			err = archiveHelper.addBinlogMetadata(binlog, &BinlogMetadata{previousGTIDs: emptyPosition})

			require.NoError(t, err)
			assert.Equal(t, tt.base, archiveHelper.toDTO().GTIDArchived)
			assert.Equal(t, binlog1, archiveHelper.toDTO().LastUploadedBinlog)

			// A valid successor advances the checkpoint even without the current header.
			err = archiveHelper.addBinlogMetadata(binlog, &BinlogMetadata{previousGTIDs: nextPosition})

			require.NoError(t, err)
			assert.Equal(t, tt.expected, archiveHelper.toDTO().GTIDArchived)
			assert.Equal(t, binlog1, archiveHelper.toDTO().LastUploadedBinlog)
		})
	}
}

// TestMariaDBGTIDContainAfterUpdate tests that Contain works correctly after Update operations,
// which is the actual pattern used in the production GTID filter.
func TestMariaDBGTIDContainAfterUpdate(t *testing.T) {
	tests := []struct {
		name         string
		initial      string
		update       string
		checkContain string
		wantContain  bool
	}{
		{
			name:         "After update with higher seq, contains lower",
			initial:      "0-1-50",
			update:       "0-1-100",
			checkContain: "0-1-75",
			wantContain:  true,
		},
		{
			name:         "After update, does not contain higher than updated",
			initial:      "0-1-50",
			update:       "0-1-100",
			checkContain: "0-1-150",
			wantContain:  false,
		},
		{
			name:         "Equal sets are contained",
			initial:      "0-1-100",
			update:       "0-1-100",
			checkContain: "0-1-100",
			wantContain:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			base, err := mysql.ParseMariadbGTIDSet(tt.initial)
			assert.NoError(t, err)
			baseMariaDB := base.(*mysql.MariadbGTIDSet)

			err = baseMariaDB.Update(tt.update)
			assert.NoError(t, err)

			check, err := mysql.ParseMariadbGTIDSet(tt.checkContain)
			assert.NoError(t, err)

			result := baseMariaDB.Contain(check)
			assert.Equal(t, tt.wantContain, result,
				"Contain(%s) after Update(%s) on %s", tt.checkContain, tt.update, tt.initial)
		})
	}
}

// TestMariaDBGTIDFilter_ShouldUpload_FirstRun tests the first binlog upload scenario
func TestMariaDBGTIDFilter_ShouldUpload_FirstRun(t *testing.T) {
	filter := mariadbGtidFilter{
		binlogsFolder: "/var/lib/mysql",
		flavor:        mysql.MariaDBFlavor,
		gtidArchived:  nil, // First run - no archived GTIDs
	}

	// On first run with no next binlog, should return false
	result := filter.shouldUpload("mysql-bin.000001", "")
	assert.False(t, result, "Should return false when there's no next binlog")
}
