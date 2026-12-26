package internal

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestDeletePolicyKeepsAncestorsAndExcludesPermanentFromCounts(t *testing.T) {
	policy, err := ParseRetentionPolicy(strings.NewReader("version: 1\nretain: {full: 1}"))
	require.NoError(t, err)
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	p := &DeletionPlan{Backups: map[string]DeletionBackup{}}
	for i, name := range []string{"obsolete", "base", "parent", "recentFull", "delta", "permanent"} {
		b := DeletionBackup{Name: name, ProtectionKnown: true, DependenciesKnown: true, FinishTime: now.Add(time.Duration(i-6) * time.Hour)}
		switch name {
		case "parent":
			b.Parent, b.Base = "base", "base"
		case "delta":
			b.Parent, b.Base = "parent", "base"
		case "permanent":
			b.Permanent = true
		}
		p.Backups[name] = b
	}
	require.NoError(t, p.applyRetentionPolicy(policy, now))
	require.Equal(t, []string{"obsolete"}, p.TargetNames())
	policy, err = ParseRetentionPolicy(strings.NewReader("version: 1\nretain: {last: 1}"))
	require.NoError(t, err)
	require.NoError(t, p.applyRetentionPolicy(policy, now))
	require.Equal(t, []string{"obsolete"}, p.TargetNames())

	delete(p.Backups, "parent")
	require.ErrorContains(t, p.applyRetentionPolicy(policy, now), "unknown ancestor")
}

func TestDeletePolicyParse(t *testing.T) {
	for _, input := range []string{
		"", "{}", "version: 1", "retain: {last: 1}", "version: 2\nretain: {full: 1}",
		"version: 1\nretain: {}", "version: 1\nretain: {full: 0}", "version: 1\nretain: {last: -1}",
		"version: 1\nretain: {daily: 1, monthly: null}", "version: 1\nretain: {weekly: 1.5}",
		"version: 1\nretain: {full: 4, full: 2}", "version: 1\nretain: {full: 1, monhtly: 12}",
		"version: 1\nretain: {full: 1}\nwal_depth: 1d", "version: 1\nrecovery_window: 0d",
		"version: 1\nretain: {within: 999999999d}", "version: 1\nretain: {within: 6m}",
		"version: 1\nretain: {full: 1}\n---\nversion: 1", "version: 1\nretain: {full: &n 2, daily: *n}",
	} {
		_, err := ParseRetentionPolicy(strings.NewReader(input))
		require.Error(t, err, input)
	}
	policy, err := ParseRetentionPolicy(strings.NewReader(`{"version":1,"recovery_window":"2d","retain":{"full":4,"within":"12h"}}`))
	require.NoError(t, err)
	require.Equal(t, 48*time.Hour, policy.window)
	require.Equal(t, 12*time.Hour, policy.within)
	require.Equal(t, 4, policy.full)
}

func TestDeletePolicySelection(t *testing.T) {
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	// Dec 31 and Jan 1 are in the same ISO week. The two Jan 2 backups
	// are in the same UTC day despite the offset on the newest one.
	times := map[string]time.Time{
		"a": time.Date(2024, 11, 1, 0, 0, 0, 0, time.UTC),
		"b": time.Date(2025, 12, 21, 0, 0, 0, 0, time.UTC),
		"c": now.Add(-48 * time.Hour), "d": now.Add(-24 * time.Hour),
		"e": now.Add(-12 * time.Hour), "f": now.Add(-2 * time.Hour).In(time.FixedZone("west", -11*3600)),
		"permanent": now,
	}
	for _, tc := range []struct {
		rule    string
		delete  []string
		wantErr string
	}{
		{"recovery_window: 1d", []string{"a", "b"}, ""},
		{"retain: {within: 24h}", []string{"a", "b", "c"}, ""},
		{"retain: {last: 2}", []string{"a", "b", "c", "d"}, ""},
		{"retain: {daily: 2}", []string{"a", "b", "c", "e"}, ""},
		{"retain: {weekly: 2}", []string{"a", "c", "d", "e"}, ""},
		{"retain: {monthly: 2}", []string{"a", "b", "d", "e"}, ""},
		{"retain: {yearly: 3}", []string{"b", "d", "e"}, ""},
		{"recovery_window: 1d\nretain: {full: 2, weekly: 2}", []string{"a"}, ""},
		{"retain: {within: 1h}", nil, "no non-permanent"},
		{"retain: {full: 7}", nil, "not enough"},
		{"retain: {last: 7}", nil, "not enough"},
		{"recovery_window: 500d", []string{}, ""},
		{"recovery_window: 500d\nretain: {full: 7}", nil, "not enough"},
	} {
		t.Run(tc.rule, func(t *testing.T) {
			policy, err := ParseRetentionPolicy(strings.NewReader("version: 1\n" + tc.rule))
			require.NoError(t, err)
			p := &DeletionPlan{Backups: map[string]DeletionBackup{}}
			for name, finish := range times {
				p.Backups[name] = DeletionBackup{Name: name, ProtectionKnown: true, DependenciesKnown: true,
					Permanent: name == "permanent", FinishTime: finish}
			}
			err = p.applyRetentionPolicy(policy, now)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				require.Empty(t, p.Selected)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.delete, p.TargetNames())
		})
	}
}

func TestDeletePolicyWindowWithoutAnchor(t *testing.T) {
	policy, err := ParseRetentionPolicy(strings.NewReader("version: 1\nrecovery_window: 1d\nretain: {last: 1}"))
	require.NoError(t, err)
	now := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	p := &DeletionPlan{Backups: map[string]DeletionBackup{}}
	for i, name := range []string{"permanent", "at-edge", "recent"} {
		p.Backups[name] = DeletionBackup{Name: name, Permanent: i == 0, ProtectionKnown: true, DependenciesKnown: true,
			FinishTime: now.Add(time.Duration(i-2) * 24 * time.Hour)}
	}
	require.NoError(t, p.applyRetentionPolicy(policy, now))
	require.Empty(t, p.Selected)
	require.Len(t, p.Warnings, 1)
	require.Contains(t, p.Warnings[0], "no non-permanent backup finished before")
}
