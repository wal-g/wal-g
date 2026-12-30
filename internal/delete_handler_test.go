package internal

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/wal-g/wal-g/internal/multistorage"
	"github.com/wal-g/wal-g/internal/multistorage/policies"
	"github.com/wal-g/wal-g/internal/multistorage/stats"
	"github.com/wal-g/wal-g/pkg/storages/memory"
	"github.com/wal-g/wal-g/pkg/storages/storage"
	"github.com/wal-g/wal-g/utility"
	"go.uber.org/mock/gomock"
)

type testBackupObject struct {
	DefaultBackupObject
	storageName   string
	isFull        bool
	baseName      string
	incrementFrom string
}

func (b testBackupObject) GetStorage() string           { return b.storageName }
func (b testBackupObject) IsFullBackup() bool           { return b.isFull }
func (b testBackupObject) GetBaseBackupName() string    { return b.baseName }
func (b testBackupObject) GetIncrementFromName() string { return b.incrementFrom }

func newTestBackup(storageName, name string, isFull bool, base, from string) BackupObject {
	object := storage.NewLocalObject(name+utility.SentinelSuffix, time.Time{}, 0)
	return testBackupObject{DefaultBackupObject{object}, storageName, isFull, base, from}
}

func newFullTestBackup(storageName, name string) BackupObject {
	return newTestBackup(storageName, name, true, name, name)
}

func newDeltaTestBackup(storageName, name, base, from string) BackupObject {
	return newTestBackup(storageName, name, false, base, from)
}

func TestDeleteTargetPreservesOtherStoragesAndSkippedFolders(t *testing.T) {
	collector := stats.NewMockCollector(gomock.NewController(t))
	collector.EXPECT().AllAliveStorages(gomock.Any()).Return([]string{"s1", "s2"}, nil)
	collector.EXPECT().SpecificStorage(gomock.Any(), "s1").Return(true, nil)
	collector.EXPECT().ReportOperationResult(gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes()
	const name = "base_001"
	keys := []string{name + utility.SentinelSuffix, name + "/payload", name + "/protected/data", name + "/ignored/data"}
	folders := map[string]storage.Folder{}
	var backups []BackupObject
	for _, destination := range []string{"s1", "s2"} {
		folder := memory.NewFolder("repository/", memory.NewKVS())
		folders[destination] = folder
		for _, key := range keys {
			require.NoError(t, folder.PutObject(t.Context(), utility.BaseBackupPath+key, strings.NewReader("data")))
		}
		backups = append(backups, newFullTestBackup(destination, name))
	}
	folder := multistorage.SetPolicies(multistorage.NewFolder(folders, collector), policies.UniteAllStorages)
	folder, err := multistorage.UseAllAliveStorages(t.Context(), folder)
	require.NoError(t, err)
	handler := NewDeleteHandler(folder, backups, func(a, b storage.Object) bool { return a.GetName() < b.GetName() },
		SkipFolderFunc(func(name string) bool { return strings.HasSuffix(strings.TrimRight(name, "/"), "/protected") }))
	require.NoError(t, handler.DeleteTarget(t.Context(), backups[0], true, false,
		func(name string) bool { return !strings.HasSuffix(strings.TrimRight(name, "/"), "/ignored") }))
	for destination, folder := range folders {
		for i, key := range keys {
			exists, err := folder.Exists(t.Context(), utility.BaseBackupPath+key)
			require.NoError(t, err)
			require.Equal(t, destination == "s2" || i >= 2, exists, "%s/%s", destination, key)
		}
	}
}

func TestDeleteTargetAllowsPermanentButSweepsProtectIt(t *testing.T) {
	const permanentName = "base_000000010000000000000001"
	const otherName = "base_000000010000000000000002"
	isPermanent := func(object storage.Object) bool {
		return strings.Contains(object.GetName(), permanentName)
	}
	assertDeleted := func(t *testing.T, folder storage.Folder) {
		t.Helper()
		for _, key := range []string{permanentName + utility.SentinelSuffix, permanentName + "/part_1"} {
			exists, err := folder.Exists(t.Context(), utility.BaseBackupPath+key)
			require.NoError(t, err)
			require.False(t, exists, "%s should be deleted", key)
		}
	}
	assertProtected := func(t *testing.T, folder storage.Folder) {
		t.Helper()
		for _, key := range []string{permanentName + utility.SentinelSuffix, permanentName + "/part_2"} {
			exists, err := folder.Exists(t.Context(), utility.BaseBackupPath+key)
			require.NoError(t, err)
			require.True(t, exists, "%s should be protected", key)
		}
	}
	newFolder := func() storage.Folder {
		folder := memory.NewFolder("repository/", memory.NewKVS())
		for _, name := range []string{permanentName, otherName} {
			require.NoError(t, folder.PutObject(t.Context(),
				utility.BaseBackupPath+name+utility.SentinelSuffix, strings.NewReader("{}")))
		}
		require.NoError(t, folder.PutObject(t.Context(), utility.BaseBackupPath+permanentName+"/part_1", strings.NewReader("data")))
		require.NoError(t, folder.PutObject(t.Context(), utility.BaseBackupPath+permanentName+"/part_2", strings.NewReader("data")))
		require.NoError(t, folder.PutObject(t.Context(), utility.BaseBackupPath+otherName+"/part_1", strings.NewReader("data")))
		return folder
	}
	newBackups := func() []BackupObject {
		backups := []BackupObject{}
		for _, name := range []string{permanentName, otherName} {
			backups = append(backups, newFullTestBackup("default", name))
		}
		return backups
	}
	less := func(a, b storage.Object) bool { return a.GetName() < b.GetName() }

	t.Run("target", func(t *testing.T) {
		folder, backups := newFolder(), newBackups()
		handler := NewDeleteHandler(folder, backups, less, IsPermanentFunc(isPermanent))
		target, err := handler.FindTargetByName(permanentName)
		require.NoError(t, err)
		require.NoError(t, handler.DeleteTarget(t.Context(), target, true, false, func(string) bool { return true }))
		assertDeleted(t, folder)
		exists, err := folder.Exists(t.Context(), utility.BaseBackupPath+otherName+utility.SentinelSuffix)
		require.NoError(t, err)
		require.True(t, exists, "unrelated backup must be kept")
	})

	t.Run("before", func(t *testing.T) {
		folder, backups := newFolder(), newBackups()
		handler := NewDeleteHandler(folder, backups, less, IsPermanentFunc(isPermanent))
		target, err := handler.FindTargetByName(otherName)
		require.NoError(t, err)
		require.NoError(t, handler.DeleteBeforeTarget(t.Context(), target, true))
		assertProtected(t, folder)
	})

	t.Run("where", func(t *testing.T) {
		folder, backups := newFolder(), newBackups()
		handler := NewDeleteHandler(folder, backups, less, IsPermanentFunc(isPermanent))
		require.NoError(t, handler.DeleteWhere(t.Context(), true,
			func(object storage.Object) bool { return true }, func(string) bool { return true }))
		assertProtected(t, folder)
	})
}

func CreateMockStorageFolder(ctx context.Context) storage.Folder {
	var folder = memory.NewFolder("in_memory/", memory.NewKVS())
	subFolder := folder.GetSubFolder("basebackups_005/")
	subFolder.PutObject(ctx, "base_123_backup_stop_sentinel.json", &bytes.Buffer{})
	subFolder.PutObject(ctx, "base_456_backup_stop_sentinel.json", strings.NewReader("{}"))
	subFolder.PutObject(ctx, "base_000_backup_stop_sentinel.json", &bytes.Buffer{}) // last put
	subFolder.PutObject(ctx, "base_123312", &bytes.Buffer{})                        // not a sentinel
	subFolder.PutObject(ctx, "base_321/nop", &bytes.Buffer{})
	subFolder.PutObject(ctx, "folder123/nop", &bytes.Buffer{})
	subFolder.PutObject(ctx, "base_456/tar_partitions/1", &bytes.Buffer{})
	subFolder.PutObject(ctx, "base_456/tar_partitions/2", &bytes.Buffer{})
	subFolder.PutObject(ctx, "base_456/tar_partitions/3", &bytes.Buffer{})
	subFolder.PutObject(ctx, "base_456/some_folder/3", &bytes.Buffer{})
	return folder
}

func CreateMockDeleteHandler(backups []BackupObject, folder storage.Folder) *DeleteHandler {
	lessFunction := func(object1, object2 storage.Object) bool { return object1.GetName() < object2.GetName() }
	deleteHandler := NewDeleteHandler(folder, backups, lessFunction)
	return deleteHandler
}

func TestDeleteOldObjects(t *testing.T) {
	folder := CreateMockStorageFolder(t.Context())
	expectedOnlyOneSavedObjectName := "basebackups_005/base_123312"
	filter := func(object storage.Object) bool {
		return object.GetName() != expectedOnlyOneSavedObjectName
	}

	folderFilter := func(path string) bool { return true }
	err := DeleteObjectsWhere(t.Context(), folder, true, filter, folderFilter)
	assert.NoError(t, err)
	savedObjects, err := storage.ListFolderRecursively(t.Context(), folder)
	assert.NoError(t, err)
	assert.Equal(t, 1, len(savedObjects))
	assert.Equal(t, expectedOnlyOneSavedObjectName, savedObjects[0].GetName())
}

func TestDeleteOldObjectsWithFilter(t *testing.T) {
	folder := CreateMockStorageFolder(t.Context())
	expectedOnlyOneSavedObjectName := "basebackups_005/base_456/some_folder/3"
	filter := func(object storage.Object) bool {
		return true
	}

	folderFilter := func(name string) bool {
		return !strings.HasPrefix(name, "basebackups_005/base_456/some_folder")
	}

	err := DeleteObjectsWhere(t.Context(), folder, true, filter, folderFilter)
	assert.NoError(t, err)
	savedObjects, err := storage.ListFolderRecursively(t.Context(), folder)
	assert.NoError(t, err)
	assert.Equal(t, 1, len(savedObjects))
	assert.Equal(t, expectedOnlyOneSavedObjectName, savedObjects[0].GetName())
}

func TestFindTargetByName(t *testing.T) {
	mockFolder := CreateMockStorageFolder(t.Context())
	objects, _, _ := mockFolder.GetSubFolder("basebackups_005/").ListFolder(t.Context())
	backupObjects := []BackupObject{NewDefaultBackupObject(objects[0])}
	deleteHandler := CreateMockDeleteHandler(backupObjects, mockFolder)

	testCases := []struct {
		target   string
		expected string
	}{
		{
			"",
			backupObjects[0].GetName(),
		},
		{
			backupObjects[0].GetName(),
			backupObjects[0].GetName(),
		},
	}

	for i, tc := range testCases {
		t.Run(fmt.Sprintf("Case %d", i), func(t *testing.T) {
			actual, err := deleteHandler.FindTargetByName(tc.target)
			assert.NoError(t, err)
			assert.Equal(t, tc.expected, actual.GetName())
		})
	}
}

func TestFindTargetByNameNotContains(t *testing.T) {
	mockFolder := CreateMockStorageFolder(t.Context())
	objects, _, _ := mockFolder.GetSubFolder("basebackups_005/").ListFolder(t.Context())
	backupObjects := []BackupObject{NewDefaultBackupObject(objects[0])}
	deleteHandler := CreateMockDeleteHandler(backupObjects, mockFolder)

	notExistTarget := "base_567_backup_stop_sentinel.json"
	actual, err := deleteHandler.FindTargetByName(notExistTarget)
	assert.Error(t, err)
	assert.Equal(t, nil, actual)
}

func TestFindTargetByNameEmpty(t *testing.T) {
	mockFolder := CreateMockStorageFolder(t.Context())
	deleteHandler := CreateMockDeleteHandler([]BackupObject{}, mockFolder)
	actual, err := deleteHandler.FindTargetByName("base_123312")
	assert.Error(t, err)
	assert.Equal(t, nil, actual)
}

var deleteBeforeBaseTime = time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)

func newTestBackupObject(name string, hours int, isFull bool) BackupObject {
	object := storage.NewLocalObject(name, deleteBeforeBaseTime.Add(time.Duration(hours)*time.Hour), 0)
	return testBackupObject{DefaultBackupObject{object}, "default", isFull, name, name}
}

func createDeleteBeforeHandler() *DeleteHandler {
	backups := []BackupObject{
		newTestBackupObject("base_003", 3, true),
		newTestBackupObject("base_001", 1, true),
		newTestBackupObject("base_004_D_003", 4, false),
		newTestBackupObject("base_002_D_001", 2, false),
	}
	return CreateMockDeleteHandler(backups, nil)
}

func TestFindTargetBefore(t *testing.T) {
	atTime := func(minutes int, zone *time.Location) string {
		return deleteBeforeBaseTime.Add(time.Duration(minutes) * time.Minute).In(zone).Format(time.RFC3339)
	}
	moscow := time.FixedZone("MSK", 3*60*60)

	testCases := []struct {
		name      string
		beforeStr string
		modifier  int
		expected  string
	}{
		{"name of full backup", "base_003", NoDeleteModifier, "base_003"},
		{"name of delta backup", "base_002_D_001", NoDeleteModifier, "base_002_D_001"},
		{"prefix matching several backups", "base_00", NoDeleteModifier, "base_004_D_003"},
		{"name of full backup with FIND_FULL", "base_003", FindFullDeleteModifier, "base_003"},
		{"name of delta backup with FIND_FULL", "base_004_D_003", FindFullDeleteModifier, "base_003"},
		{"time of full backup", atTime(180, time.UTC), NoDeleteModifier, "base_003"},
		{"time of delta backup", atTime(240, time.UTC), NoDeleteModifier, "base_004_D_003"},
		{"time between backups", atTime(150, time.UTC), NoDeleteModifier, "base_003"},
		{"time before all backups", atTime(0, time.UTC), NoDeleteModifier, "base_001"},
		{"time in another time zone", atTime(180, moscow), NoDeleteModifier, "base_003"},
		{"time of full backup with FIND_FULL", atTime(180, time.UTC), FindFullDeleteModifier, "base_003"},
		{"time of delta backup with FIND_FULL", atTime(120, time.UTC), FindFullDeleteModifier, "base_001"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			target, err := createDeleteBeforeHandler().FindTargetBefore(tc.beforeStr, tc.modifier)
			assert.NoError(t, err)
			require.NotNil(t, target)
			assert.Equal(t, tc.expected, target.GetName())
		})
	}
}

func TestFindTargetBeforeNotFound(t *testing.T) {
	testCases := []struct {
		name      string
		beforeStr string
		modifier  int
	}{
		{"unknown name", "base_999", NoDeleteModifier},
		{"unknown name with FIND_FULL", "base_999", FindFullDeleteModifier},
		{"date which is not RFC3339 is treated as a name", "2024-01-01", NoDeleteModifier},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			target, err := createDeleteBeforeHandler().FindTargetBefore(tc.beforeStr, tc.modifier)
			assert.ErrorIs(t, err, errNotFound)
			assert.Nil(t, target)
		})
	}
}

func TestFindTargetBeforeDeltaWithoutFullBackup(t *testing.T) {
	backups := []BackupObject{
		newTestBackupObject("base_002_D_001", 2, false),
		newTestBackupObject("base_003", 3, true),
	}
	handler := CreateMockDeleteHandler(backups, nil)

	target, err := handler.FindTargetBefore("base_002_D_001", FindFullDeleteModifier)
	assert.ErrorIs(t, err, errNotFound)
	assert.Nil(t, target)
}

func TestFindTargetBeforeTimeAfterAllBackups(t *testing.T) {
	after := deleteBeforeBaseTime.Add(5 * time.Hour).Format(time.RFC3339)

	target, err := createDeleteBeforeHandler().FindTargetBefore(after, NoDeleteModifier)
	assert.NoError(t, err)
	assert.Nil(t, target)
}

func TestFindTargetBeforeNoBackups(t *testing.T) {
	handler := CreateMockDeleteHandler([]BackupObject{}, nil)

	target, err := handler.FindTargetBefore(deleteBeforeBaseTime.Format(time.RFC3339), NoDeleteModifier)
	assert.NoError(t, err)
	assert.Nil(t, target)
}

func TestFindTargetBeforeForbiddenModifier(t *testing.T) {
	testCases := []struct {
		name      string
		beforeStr string
	}{
		{"by name", "base_003"},
		{"by time", deleteBeforeBaseTime.Format(time.RFC3339)},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			target, err := createDeleteBeforeHandler().FindTargetBefore(tc.beforeStr, FullDeleteModifier)
			assert.ErrorAs(t, err, &utility.ForbiddenActionError{})
			assert.Nil(t, target)
		})
	}
}

func TestFindTargetRetainAfter(t *testing.T) {
	atTime := func(minutes int) string {
		return deleteBeforeBaseTime.Add(time.Duration(minutes) * time.Minute).Format(time.RFC3339)
	}

	testCases := []struct {
		name           string
		retentionCount int
		afterStr       string
		modifier       int
		expected       string
	}{
		{"retain and name point to the same backup", 2, "base_003", NoDeleteModifier, "base_003"},
		{"name is older than retained backups", 1, "base_002_D_001", NoDeleteModifier, "base_002_D_001"},
		{"retained backups are older than name", 3, "base_004_D_003", NoDeleteModifier, "base_002_D_001"},
		{"retain exactly as many as exist", 4, "base_003", NoDeleteModifier, "base_001"},
		{"retain exactly as many as exist with time", 4, atTime(180), NoDeleteModifier, "base_001"},
		{"FULL retain exactly as many as exist", 2, "base_003", FullDeleteModifier, "base_001"},
		{"unknown name", 1, "base_999", NoDeleteModifier, "base_004_D_003"},
		{"FULL skips delta backups", 2, "base_003", FullDeleteModifier, "base_001"},
		{"FULL with name of delta backup", 1, "base_002_D_001", FullDeleteModifier, "base_003"},
		{"FULL with no full backup after name", 1, "base_004_D_003", FullDeleteModifier, "base_003"},
		{"FIND_FULL", 1, "base_004_D_003", FindFullDeleteModifier, "base_003"},
		{"time of delta backup", 1, atTime(120), NoDeleteModifier, "base_002_D_001"},
		{"time between backups", 1, atTime(150), NoDeleteModifier, "base_003"},
		{"retained backups are older than time", 3, atTime(240), NoDeleteModifier, "base_002_D_001"},
		{"FULL with time of delta backup", 1, atTime(120), FullDeleteModifier, "base_003"},
		{"FULL with no full backup after time", 1, atTime(240), FullDeleteModifier, "base_003"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			target, err := createDeleteBeforeHandler().FindTargetRetainAfter(tc.retentionCount, tc.afterStr, tc.modifier)
			assert.NoError(t, err)
			require.NotNil(t, target)
			assert.Equal(t, tc.expected, target.GetName())
		})
	}
}

func TestFindTargetRetainAfterNothingToDelete(t *testing.T) {
	afterAll := deleteBeforeBaseTime.Add(5 * time.Hour).Format(time.RFC3339)
	atThird := deleteBeforeBaseTime.Add(3 * time.Hour).Format(time.RFC3339)

	testCases := []struct {
		name     string
		afterStr string
		modifier int
	}{
		{"unknown name", "base_999", NoDeleteModifier},
		{"time after all backups", afterAll, NoDeleteModifier},
		{"retain more than exists by name", "base_003", NoDeleteModifier},
		{"retain more than exists by time", atThird, NoDeleteModifier},
		{"FULL retain more than exists by name", "base_003", FullDeleteModifier},
		{"FULL retain more than exists by time", atThird, FullDeleteModifier},
		{"FIND_FULL retain more than exists by name", "base_003", FindFullDeleteModifier},
		{"FIND_FULL retain more than exists by time", atThird, FindFullDeleteModifier},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			target, err := createDeleteBeforeHandler().FindTargetRetainAfter(10, tc.afterStr, tc.modifier)
			assert.NoError(t, err)
			assert.Nil(t, target)
		})
	}
}

func TestFindTargetRetainAfterNoBackups(t *testing.T) {
	handler := CreateMockDeleteHandler([]BackupObject{}, nil)

	target, err := handler.FindTargetRetainAfter(1, "base_001", NoDeleteModifier)
	assert.NoError(t, err)
	assert.Nil(t, target)
}

func TestFindTargetRetainAfterForbiddenModifier(t *testing.T) {
	testCases := []struct {
		name     string
		afterStr string
	}{
		{"by name", "base_003"},
		{"by time", deleteBeforeBaseTime.Format(time.RFC3339)},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			target, err := createDeleteBeforeHandler().FindTargetRetainAfter(1, tc.afterStr, ForceDeleteModifier)
			assert.ErrorAs(t, err, &utility.ForbiddenActionError{})
			assert.Nil(t, target)
		})
	}
}

func dependantBackupNames(t *testing.T, handler *DeleteHandler, target BackupObject) []string {
	t.Helper()
	backups := handler.findDependantBackups(target)
	names := make([]string, 0, len(backups))
	for _, backup := range backups {
		require.Equal(t, target.GetStorage(), backup.GetStorage(),
			"%s belongs to another storage", backup.GetBackupName())
		names = append(names, backup.GetBackupName())
	}
	require.NotEmpty(t, names, "target must always return")
	require.Equal(t, target.GetBackupName(), names[0], "target must return first")
	return names
}

func TestFindDependantBackups(t *testing.T) {
	backups := []BackupObject{
		newFullTestBackup("default", "base_001"),
		newDeltaTestBackup("default", "base_002_D_001", "base_001", "base_001"),
		newDeltaTestBackup("default", "base_003_D_002", "base_001", "base_002_D_001"),
		newDeltaTestBackup("default", "base_004_D_002", "base_001", "base_002_D_001"),
		newDeltaTestBackup("default", "base_005_D_003", "base_001", "base_003_D_002"),
		newDeltaTestBackup("default", "base_006_D_001", "base_001", "base_001"),
		newFullTestBackup("default", "base_007"),
		newDeltaTestBackup("default", "base_008_D_007", "base_007", "base_007"),
		newFullTestBackup("default", "base_009"),
	}
	byName := map[string]BackupObject{}
	for _, backup := range backups {
		byName[backup.GetBackupName()] = backup
	}

	testCases := []struct {
		name     string
		target   string
		expected []string
	}{
		{
			name:     "full backup without increments",
			target:   "base_009",
			expected: []string{"base_009"},
		},
		{
			name:   "full backup with the whole increment tree",
			target: "base_001",
			expected: []string{
				"base_001", "base_002_D_001", "base_003_D_002", "base_004_D_002", "base_005_D_003", "base_006_D_001",
			},
		},
		{
			name:     "another full backup takes only its own chain",
			target:   "base_007",
			expected: []string{"base_007", "base_008_D_007"},
		},
		{
			name:     "delta excludes its ancestors and siblings",
			target:   "base_002_D_001",
			expected: []string{"base_002_D_001", "base_003_D_002", "base_004_D_002", "base_005_D_003"},
		},
		{
			name:     "delta with a single descendant",
			target:   "base_003_D_002",
			expected: []string{"base_003_D_002", "base_005_D_003"},
		},
		{
			name:     "last delta in chain",
			target:   "base_005_D_003",
			expected: []string{"base_005_D_003"},
		},
		{
			name:     "delta of the same base in a sibling branch",
			target:   "base_006_D_001",
			expected: []string{"base_006_D_001"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			handler := CreateMockDeleteHandler(backups, nil)
			target := byName[tc.target]
			require.NotNil(t, target)

			assert.ElementsMatch(t, tc.expected, dependantBackupNames(t, handler, target))
		})
	}
}

func TestFindDependantBackupsIgnoresOtherStorages(t *testing.T) {
	s1Full := newFullTestBackup("s1", "base_001")
	s1Delta := newDeltaTestBackup("s1", "base_002_D_001", "base_001", "base_001")
	s2Full := newFullTestBackup("s2", "base_001")
	backups := []BackupObject{
		s1Full,
		s1Delta,
		s2Full,
		newDeltaTestBackup("s2", "base_002_D_001", "base_001", "base_001"),
		newDeltaTestBackup("s2", "base_003_D_002", "base_001", "base_002_D_001"),
	}

	testCases := []struct {
		name     string
		target   BackupObject
		expected []string
	}{
		{"full backup in s1", s1Full, []string{"base_001", "base_002_D_001"}},
		{"delta in s1", s1Delta, []string{"base_002_D_001"}},
		{"full backup in s2", s2Full, []string{"base_001", "base_002_D_001", "base_003_D_002"}},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			handler := CreateMockDeleteHandler(backups, nil)

			assert.ElementsMatch(t, tc.expected, dependantBackupNames(t, handler, tc.target))
		})
	}
}

func TestFindDependantBackupsIgnoresFullBackupIncrementSource(t *testing.T) {
	target := newFullTestBackup("default", "base_001")
	backups := []BackupObject{
		target,
		newTestBackup("default", "base_002", true, "base_001", "base_001"),
		newDeltaTestBackup("default", "base_003_D_001", "base_001", "base_001"),
	}
	handler := CreateMockDeleteHandler(backups, nil)

	assert.ElementsMatch(t, []string{"base_001", "base_003_D_001"}, dependantBackupNames(t, handler, target))
}

func TestFindDependantBackupsReturnsEachBackupOnce(t *testing.T) {
	target := newFullTestBackup("default", "base_001")
	delta := newDeltaTestBackup("default", "base_002_D_001", "base_001", "base_001")
	handler := CreateMockDeleteHandler([]BackupObject{target, delta, target, delta}, nil)

	assert.ElementsMatch(t, []string{"base_001", "base_002_D_001"}, dependantBackupNames(t, handler, target))
}

func relatedBackupNames(t *testing.T, handler *DeleteHandler, target BackupObject) []string {
	t.Helper()
	backups := handler.findRelatedBackups(target)
	names := make([]string, 0, len(backups))
	for _, backup := range backups {
		require.Equal(t, target.GetStorage(), backup.GetStorage(),
			"%s belongs to another storage", backup.GetBackupName())
		names = append(names, backup.GetBackupName())
	}
	return names
}

func TestFindRelatedBackups(t *testing.T) {
	backups := []BackupObject{
		newFullTestBackup("default", "base_001"),
		newDeltaTestBackup("default", "base_002_D_001", "base_001", "base_001"),
		newDeltaTestBackup("default", "base_003_D_002", "base_001", "base_002_D_001"),
		newDeltaTestBackup("default", "base_004_D_001", "base_001", "base_001"),
		newFullTestBackup("default", "base_005"),
		newDeltaTestBackup("default", "base_006_D_005", "base_005", "base_005"),
		newFullTestBackup("default", "base_007"),
		newDeltaTestBackup("default", "base_009_D_008", "base_008", "base_008"),
		newDeltaTestBackup("default", "base_010_D_009", "base_008", "base_009_D_008"),
	}
	byName := map[string]BackupObject{}
	for _, backup := range backups {
		byName[backup.GetBackupName()] = backup
	}

	testCases := []struct {
		name     string
		target   BackupObject
		expected []string
	}{
		{
			name:     "full backup without increments",
			target:   byName["base_007"],
			expected: []string{"base_007"},
		},
		{
			name:     "full backup with increments",
			target:   byName["base_001"],
			expected: []string{"base_001", "base_002_D_001", "base_003_D_002", "base_004_D_001"},
		},
		{
			name:     "delta includes base backup and sibling deltas",
			target:   byName["base_003_D_002"],
			expected: []string{"base_001", "base_002_D_001", "base_003_D_002", "base_004_D_001"},
		},
		{
			name:     "delta with missing base backup returns deltas with same base",
			target:   byName["base_010_D_009"],
			expected: []string{"base_009_D_008", "base_010_D_009"},
		},
		{
			name:     "unrelated target not in handler returns empty",
			target:   newFullTestBackup("default", "base_999"),
			expected: []string{},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			handler := CreateMockDeleteHandler(backups, nil)

			assert.ElementsMatch(t, tc.expected, relatedBackupNames(t, handler, tc.target))
		})
	}
}

func TestFindRelatedBackupsIgnoresOtherStorages(t *testing.T) {
	s1Full := newFullTestBackup("s1", "base_001")
	s1Delta := newDeltaTestBackup("s1", "base_002_D_001", "base_001", "base_001")
	s2Full := newFullTestBackup("s2", "base_001")
	s2Delta := newDeltaTestBackup("s2", "base_003_D_002", "base_001", "base_002_D_001")
	backups := []BackupObject{
		s1Full,
		s1Delta,
		s2Full,
		newDeltaTestBackup("s2", "base_002_D_001", "base_001", "base_001"),
		s2Delta,
	}

	testCases := []struct {
		name     string
		target   BackupObject
		expected []string
	}{
		{"full backup in s1", s1Full, []string{"base_001", "base_002_D_001"}},
		{"delta in s1", s1Delta, []string{"base_001", "base_002_D_001"}},
		{"delta in s2", s2Delta, []string{"base_001", "base_002_D_001", "base_003_D_002"}},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			handler := CreateMockDeleteHandler(backups, nil)

			assert.ElementsMatch(t, tc.expected, relatedBackupNames(t, handler, tc.target))
		})
	}
}
