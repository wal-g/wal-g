package greenplum

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strings"

	"github.com/wal-g/wal-g/internal"
	"github.com/wal-g/wal-g/internal/databases/greenplum/ao"
	"github.com/wal-g/wal-g/internal/databases/greenplum/pax"
	"github.com/wal-g/wal-g/internal/databases/postgres"
	"github.com/wal-g/wal-g/pkg/storages/storage"
	"github.com/wal-g/wal-g/utility"
)

func loadDeletionBackup(ctx context.Context, root storage.Folder, name string) (internal.DeletionBackup, error) {
	var s BackupSentinelDto
	doc, err := internal.ReadDeletionMetadata(ctx, root.GetSubFolder(utility.BaseBackupPath),
		name+utility.SentinelSuffix, &s, "increment_from", "increment_full_name")
	if err != nil {
		return internal.DeletionBackup{}, err
	}
	b := internal.DeletionBackup{Name: name, Metadata: BackupSentinelDto{}, Problem: doc.Problem}
	if b.Problem == nil {
		b.Metadata, b.FinishTime = s, s.FinishTime
		b.Permanent, b.ProtectionKnown = doc.Bool("is_permanent")
		b.Problem = internal.ValidateDeletionIncrement(name, s.IncrementFrom, s.IncrementFullName, s.IncrementCount, false, false)
		b.DependenciesKnown = b.Problem == nil
	}
	b.SetDependencyNames(s.IncrementFrom, s.IncrementFullName, doc)
	return b, nil
}

type deletionSegment struct {
	root     storage.Folder
	backups  map[string]internal.DeletionBackup
	targets  map[string]bool
	retained map[string]bool
	plan     *internal.DeletionPlan
}

var recoveryClusterDelta = regexp.MustCompile(`^backup_[0-9]{8}T[0-9]{6}Z_D_([0-9]{8}T[0-9]{6}Z)$`)

func clusterBackupTimestamp(name string) string {
	if len(name) < BackupNameLength || !strings.HasPrefix(name, BackupNamePrefix) {
		return ""
	}
	return name[len(BackupNamePrefix):BackupNameLength]
}

func PlanRecoveryDeletion(ctx context.Context, root storage.Folder, destination string,
	names []string, logs bool) (*internal.DeletionPlan, error) {
	isBackupName := func(name string) bool { return strings.HasPrefix(name, "backup_") }
	p, err := internal.NewDeletionPlan(ctx, root, destination, names, true, isBackupName, loadDeletionBackup)
	if err != nil {
		return p, err
	}
	if err := p.CheckDeltaParents(ctx, clusterBackupTimestamp, recoveryClusterDelta); err != nil {
		return p, err
	}
	state := greenplumDeletionPlanner{plan: p, segments: map[int]*deletionSegment{},
		retainedMappingsKnown: true}
	if err := state.resolveMappings(ctx); err != nil {
		return p, err
	}
	if err := state.prepareCluster(ctx); err != nil {
		return p, err
	}
	ids := state.segmentIDs()
	for _, id := range ids {
		if err := state.prepareSegment(ctx, id); err != nil {
			return p, err
		}
	}
	for _, id := range ids {
		if err := state.prepareReclamation(ctx, id, logs); err != nil {
			return p, err
		}
	}
	return p, nil
}

type greenplumDeletionPlanner struct {
	plan                  *internal.DeletionPlan
	segments              map[int]*deletionSegment
	retainedMappingsKnown bool
}

func (g *greenplumDeletionPlanner) segmentIDs() []int {
	ids := make([]int, 0, len(g.segments))
	for id := range g.segments {
		ids = append(ids, id)
	}
	sort.Ints(ids)
	return ids
}

func (g *greenplumDeletionPlanner) loadSegment(ctx context.Context, id int) (*deletionSegment, error) {
	if segment, ok := g.segments[id]; ok {
		return segment, nil
	}
	seg := &deletionSegment{root: g.plan.Root.GetSubFolder(FormatSegmentStoragePrefix(id)),
		backups: map[string]internal.DeletionBackup{}, targets: map[string]bool{}, retained: map[string]bool{}}
	objects, _, err := seg.root.GetSubFolder(utility.BaseBackupPath).ListFolder(ctx)
	if err != nil {
		return nil, err
	}
	for _, obj := range objects {
		key := strings.TrimLeft(obj.GetName(), "/")
		if !strings.HasSuffix(key, utility.SentinelSuffix) {
			continue
		}
		name := strings.TrimSuffix(key, utility.SentinelSuffix)
		b, err := postgres.LoadDeletionBackup(ctx, seg.root, name)
		if err != nil {
			return nil, err
		}
		seg.backups[name] = b
	}
	g.segments[id] = seg
	return seg, nil
}

func (g *greenplumDeletionPlanner) resolveMappings(ctx context.Context) error {
	for name := range g.plan.Backups {
		s := g.plan.Backups[name].Metadata.(BackupSentinelDto)
		if len(s.Segments) == 0 {
			g.plan.Defer("segment mapping unavailable for cluster backup " + name)
			if !g.plan.Selected[name] {
				g.retainedMappingsKnown = false
			}
			continue
		}
		for _, meta := range s.Segments {
			if err := g.resolveSegment(ctx, name, &s, meta); err != nil {
				return err
			}
		}
	}
	return nil
}

func (g *greenplumDeletionPlanner) resolveSegment(ctx context.Context, name string, s *BackupSentinelDto, meta SegmentMetadata) error {
	seg, err := g.loadSegment(ctx, meta.ContentID)
	if err != nil {
		return err
	}
	segName, err := resolveDeletionSegment(meta, seg.backups)
	if err != nil {
		return err
	}
	if segName == "" {
		g.plan.Defer(fmt.Sprintf("segment %d mapping unavailable for %s (legacy ID %s)", meta.ContentID, name, meta.BackupID))
		if !g.plan.Selected[name] {
			g.retainedMappingsKnown = false
		}
		return nil
	}
	g.plan.Details = append(g.plan.Details, fmt.Sprintf("cluster=%s segment=%d backup=%s storage=%s",
		name, meta.ContentID, segName, g.plan.StorageName))
	if _, exists := seg.backups[segName]; !exists {
		b, err := postgres.LoadDeletionBackup(ctx, seg.root, segName)
		if err != nil {
			return err
		}
		seg.backups[segName] = b
	}
	if g.plan.Selected[name] {
		seg.targets[segName] = true
		return nil
	}
	seg.retained[segName] = true
	return extendSegmentProtection(ctx, g.plan.Root, s, meta, segName, seg)
}

func (g *greenplumDeletionPlanner) prepareCluster(ctx context.Context) error {
	var sidecars []string
	retained := g.plan.Retained()
	for _, name := range g.plan.TargetNames() {
		shared := !g.retainedMappingsKnown
		for i := range retained {
			s := retained[i].Metadata.(BackupSentinelDto)
			if s.RestorePoint != nil && *s.RestorePoint == name {
				shared = true
				break
			}
		}
		if !shared {
			sidecars = append(sidecars, RestorePointMetadataFileName(name))
		} else {
			g.plan.Defer("restore point retained because its ownership is shared or unknown: " + name)
		}
	}
	return g.plan.PrepareTargets(ctx, sidecars)
}

func (g *greenplumDeletionPlanner) prepareSegment(ctx context.Context, id int) error {
	seg := g.segments[id]
	if len(seg.targets) == 0 {
		return nil
	}
	if !g.retainedMappingsKnown {
		g.plan.Defer(fmt.Sprintf("segment %d retained: unknown surviving cluster mapping", id))
		return nil
	}
	var targets []string
	for name := range seg.targets {
		if seg.retained[name] {
			g.plan.Defer(fmt.Sprintf("segment %d backup %s is shared by a retained cluster backup", id, name))
			continue
		}
		targets = append(targets, name)
	}
	if len(targets) == 0 {
		return nil
	}
	loader := func(ctx context.Context, root storage.Folder, name string) (internal.DeletionBackup, error) {
		if b, ok := seg.backups[name]; ok {
			return b, nil
		}
		return postgres.LoadDeletionBackup(ctx, root, name)
	}
	isBackupName := func(name string) bool { return strings.HasPrefix(name, "base_") }
	var retained []string
	for name := range seg.retained {
		retained = append(retained, name)
	}
	sp, err := internal.NewDeletionPlan(ctx, seg.root, g.plan.StorageName, targets, true, isBackupName, loader, retained...)
	if err != nil {
		return err
	}
	if err := postgres.CheckRecoveryDeltaNames(ctx, sp); err != nil {
		return err
	}
	for name := range sp.Selected {
		if seg.retained[name] {
			sp.Close()
			return fmt.Errorf("segment cascade would delete retained cluster dependency %d/%s", id, name)
		}
	}
	seg.plan = sp
	err = sp.PrepareTargets(ctx, nil)
	g.plan.Absorb(sp)
	return err
}

func (g *greenplumDeletionPlanner) prepareReclamation(ctx context.Context, id int, logs bool) error {
	sp := g.segments[id].plan
	if sp == nil {
		return nil
	}
	defer g.plan.Absorb(sp)
	retained := sp.Retained()
	for i := range retained {
		if err := sp.CheckRetainedAncestry(retained[i]); err != nil {
			sp.Defer(fmt.Sprintf("segment %d shared files retained: %v", id, err))
			if logs {
				sp.Defer(fmt.Sprintf("segment %d WALs retained: %v", id, err))
			}
			return nil
		}
	}
	pgVersions := make(map[string]PgVersion)
	collectPgVersions(pgVersions, sp.Backups)
	if err := planSegmentShared(ctx, sp, pgVersions); err != nil {
		return err
	}
	if logs {
		if err := postgres.PlanRecoveryWALs(ctx, sp); err != nil {
			return err
		}
	}
	return nil
}

func resolveDeletionSegment(meta SegmentMetadata, catalog map[string]internal.DeletionBackup) (string, error) {
	if meta.BackupName != "" {
		if err := internal.ValidateRecoveryName(meta.BackupName); err != nil {
			return "", err
		}
		if !strings.HasPrefix(meta.BackupName, "base_") {
			return "", fmt.Errorf("invalid segment backup name %s", meta.BackupName)
		}
		id := segmentDeletionID(catalog[meta.BackupName].Metadata)
		if id != "" && meta.BackupID != "" && id != meta.BackupID {
			return "", fmt.Errorf("conflicting segment name/ID for %s", meta.BackupName)
		}
		return meta.BackupName, nil
	}
	if meta.BackupID == "" {
		return "", nil
	}
	match := ""
	for name := range catalog {
		if segmentDeletionID(catalog[name].Metadata) == meta.BackupID {
			if match != "" {
				return "", fmt.Errorf("ambiguous segment backup ID %s", meta.BackupID)
			}
			match = name
		}
	}
	return match, nil
}

func segmentDeletionID(metadata any) string {
	data, ok := metadata.(postgres.DeletionBackupMetadata)
	if !ok {
		return ""
	}
	raw, _ := json.Marshal(data.Identity)
	var id struct {
		ID string `json:"id"`
	}
	_ = json.Unmarshal(raw, &id)
	return id.ID
}

func extendSegmentProtection(ctx context.Context, root storage.Folder, cluster *BackupSentinelDto,
	meta SegmentMetadata, name string, seg *deletionSegment) error {
	b := seg.backups[name]
	data := b.Metadata.(postgres.DeletionBackupMetadata)
	if cluster.IsPermanent {
		b.Permanent, b.ProtectionKnown = true, true
	}
	if b.Permanent {
		lsn, err := postgres.ParseLSN(meta.RestorePointLSN)
		if meta.RestorePointLSN == "" && cluster.RestorePoint != nil {
			if err := internal.ValidateRecoveryName(*cluster.RestorePoint); err != nil {
				return err
			}
			var point RestorePointMetadata
			doc, readErr := internal.ReadDeletionMetadata(ctx, root.GetSubFolder(utility.BaseBackupPath),
				RestorePointMetadataFileName(*cluster.RestorePoint), &point)
			if readErr != nil {
				return readErr
			}
			if doc.Problem == nil && (point.Name == "" || point.Name == *cluster.RestorePoint) {
				lsn, err = postgres.ParseLSN(point.LsnBySegment[meta.ContentID])
			}
		}
		if err != nil || lsn < data.Meta.FinishLsn || lsn == ^postgres.LSN(0) {
			data.LogsKnown = false
		} else {
			data.Meta.FinishLsn = lsn + 1
		}
	}
	b.Metadata = data
	seg.backups[name] = b
	return nil
}

// PgVersion is the PostgreSQL server_version_num recorded in a segment backup.
type PgVersion int

// Greenplum 6 and 7 use PostgreSQL 9.4 and 12 respectively.
func (v PgVersion) isGreenplum() bool {
	return v/100 == 904 || v/10000 == 12
}

func collectPgVersions(versions map[string]PgVersion, backups map[string]internal.DeletionBackup) {
	for name := range backups {
		data, _ := backups[name].Metadata.(postgres.DeletionBackupMetadata)
		version := PgVersion(cmp.Or(data.Sentinel.PgVersion, data.Meta.PgVersion))
		if previous, ok := versions[name]; ok && previous != version {
			version = 0 // Keep checking PAX if the version is ambiguous.
		}
		versions[name] = version
	}
}

func planSegmentShared(ctx context.Context, p *internal.DeletionPlan, pgVersions map[string]PgVersion) error {
	retained := p.Retained()
	if err := planSharedFamily(ctx, p, retained, ao.StoragePath, ao.FilesMetadataName, ao.KeySuffix); err != nil {
		return err
	}
	for name := range p.Backups {
		if !pgVersions[name].isGreenplum() {
			paxBackups := slices.DeleteFunc(retained, func(b internal.DeletionBackup) bool {
				return pgVersions[b.Name].isGreenplum()
			})
			return planSharedFamily(ctx, p, paxBackups, pax.StoragePath, pax.FilesMetadataName, pax.KeySuffix)
		}
	}
	return nil
}

func planSharedFamily(ctx context.Context, p *internal.DeletionPlan, retained []internal.DeletionBackup,
	family, manifest, suffix string) error {
	base := p.Root.GetSubFolder(utility.BaseBackupPath)
	refs, err := internal.NewDeletionReferences()
	if err != nil {
		return err
	}
	defer refs.Close()
	for i := range retained {
		name := retained[i].Name
		problem, err := walkSharedManifest(ctx, base, name+"/"+manifest, refs.Add)
		if err != nil {
			return err
		}
		if problem != nil {
			p.Defer(family + " retained: unknown references for " + name + ": " + problem.Error())
			return nil
		}
	}
	if err := refs.Seal(); err != nil {
		return err
	}
	return p.PlanObjectsChecked(ctx, "unreferenced "+family, base.GetSubFolder(family), func(obj storage.Object) (bool, error) {
		key := strings.TrimLeft(obj.GetName(), "/")
		if !strings.HasSuffix(key, suffix) || strings.Contains(key, "/") {
			return false, nil
		}
		live, err := refs.Contains(key)
		return !live, err
	})
}

func walkSharedManifest(ctx context.Context, base storage.Folder, key string,
	visit func(string) error) (problem, operational error) {
	r, err := base.ReadObject(ctx, key)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, err
		}
		return &internal.UnavailableDeletionMetadataError{Key: key, Err: err}, nil
	}
	var visitorErr error
	problem, operational = internal.WalkDeletionManifest(r, func(key string, _ int64) error {
		visitorErr = visit(key)
		return visitorErr
	}, "")
	closeErr := r.Close()
	if visitorErr != nil {
		return nil, errors.Join(visitorErr, closeErr)
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if errors.Is(operational, context.Canceled) || errors.Is(operational, context.DeadlineExceeded) {
		return nil, operational
	}
	if err := errors.Join(operational, closeErr); err != nil {
		return &internal.UnavailableDeletionMetadataError{Key: key, Err: err}, nil
	}
	return problem, nil
}
