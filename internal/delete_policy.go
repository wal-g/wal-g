package internal

import (
	"context"
	"fmt"
	"io"
	"maps"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/wal-g/wal-g/internal/multistorage"
	"github.com/wal-g/wal-g/pkg/storages/storage"
	"gopkg.in/yaml.v3"
)

// RetentionPolicy contains only keep rules. The policy cannot request a forced deletion.
type RetentionPolicy struct {
	window, within time.Duration
	full, last     int
	calendar       map[string]int
}

// ParseRetentionPolicy reads one YAML or JSON document. Reject ambiguous settings
// (including explicit zero and null) instead of silently turning off a keep rule.
func ParseRetentionPolicy(r io.Reader) (RetentionPolicy, error) {
	var p RetentionPolicy
	d := yaml.NewDecoder(r)
	var doc yaml.Node
	if err := d.Decode(&doc); err != nil {
		return p, fmt.Errorf("read retention policy: %w", err)
	}
	if err := d.Decode(new(yaml.Node)); err != io.EOF {
		return p, fmt.Errorf("expected a single retention policy document")
	}
	fields, err := policyFields(doc.Content[0])
	if err != nil {
		return p, err
	}
	if v := fields["version"]; v == nil || v.Tag != "!!int" || v.Value != "1" {
		return p, fmt.Errorf("expected policy version: 1")
	}
	for key, v := range fields {
		switch key {
		case "version":
			continue
		case "recovery_window":
			p.window, err = policyDuration(v)
		case "retain":
			err = p.parseRetain(v)
		default:
			return p, fmt.Errorf("unknown policy field %q", key)
		}
		if err != nil {
			return p, fmt.Errorf("%s: %w", key, err)
		}
	}
	if len(fields) == 1 {
		return p, fmt.Errorf("empty retention policy")
	}
	return p, nil
}

func policyFields(n *yaml.Node) (map[string]*yaml.Node, error) {
	if n.Kind != yaml.MappingNode || n.Tag != "!!map" || len(n.Content) == 0 {
		return nil, fmt.Errorf("expected a non-empty mapping")
	}
	fields := map[string]*yaml.Node{}
	for i := 0; i < len(n.Content); i += 2 {
		k := n.Content[i]
		if k.Kind != yaml.ScalarNode || k.Tag != "!!str" || fields[k.Value] != nil {
			return nil, fmt.Errorf("invalid or duplicate key %q at line %d", k.Value, k.Line)
		}
		fields[k.Value] = n.Content[i+1]
	}
	return fields, nil
}

func policyDuration(n *yaml.Node) (time.Duration, error) {
	s := n.Value
	invalid := fmt.Errorf("expected 1..99999 hours or days (e.g. 12h or 14d)")
	if n.Kind != yaml.ScalarNode || n.Tag != "!!str" || len(s) < 2 || s[0] == '0' {
		return 0, invalid
	}
	count, err := strconv.ParseUint(s[:len(s)-1], 10, 32)
	if err != nil || count > 99999 {
		return 0, invalid
	}
	switch s[len(s)-1] {
	case 'h':
		return time.Duration(count) * time.Hour, nil
	case 'd':
		return time.Duration(count) * 24 * time.Hour, nil
	default:
		return 0, invalid
	}
}

func (p *RetentionPolicy) parseRetain(n *yaml.Node) error {
	fields, err := policyFields(n)
	if err != nil {
		return err
	}
	p.calendar = make(map[string]int)
	for key, v := range fields {
		if key == "within" {
			p.within, err = policyDuration(v)
			if err != nil {
				return fmt.Errorf("within: %w", err)
			}
			continue
		}
		count, err := strconv.ParseUint(v.Value, 10, 31)
		if err != nil || v.Tag != "!!int" || count == 0 || v.Value[0] == '0' {
			return fmt.Errorf("%s: expected a positive decimal integer", key)
		}
		switch key {
		case "full":
			p.full = int(count)
		case "last":
			p.last = int(count)
		case "daily", "weekly", "monthly", "yearly":
			p.calendar[key] = int(count)
		default:
			return fmt.Errorf("unknown keep rule %q", key)
		}
	}
	return nil
}

// NewPolicyDeletionPlan discovers published backups without requiring explicit
// deletion targets or cascading a target deletion to its descendants.
func NewPolicyDeletionPlan(ctx context.Context, root storage.Folder, storageName, backupPrefix string, load DeletionLoader,
	policy RetentionPolicy, now time.Time) (*DeletionPlan, error) {
	if err := multistorage.EnsureSingleStorageIsUsed(root); err != nil {
		return nil, err
	}
	p := &DeletionPlan{Root: root, StorageName: storageName, Backups: map[string]DeletionBackup{}, Selected: map[string]bool{}}
	if err := p.discoverBackups(ctx, nil, load, nil); err != nil {
		return nil, err
	}
	if err := p.checkUnpublishedBackups(ctx, backupPrefix); err != nil {
		return nil, err
	}
	if err := p.applyRetentionPolicy(policy, now); err != nil {
		return nil, err
	}
	return p, nil
}

// A failed push and an interrupted deletion can both leave data without a
// sentinel. Neither a writer's absence nor ownership follows from the name.
func (p *DeletionPlan) checkUnpublishedBackups(ctx context.Context, prefix string) error {
	var names []string
	for _, folder := range p.uncheckedPrefixes {
		name := path.Base(folder.GetPath())
		if !strings.HasPrefix(name, prefix) {
			continue
		}
		hasPayload, err := recoveryPrefixHasPayload(ctx, folder)
		if err != nil {
			return err
		}
		if hasPayload {
			names = append(names, name)
		}
	}
	if len(names) == 0 {
		return nil
	}
	slices.Sort(names)
	return fmt.Errorf("unpublished backup data in %q: check for active writers and missing sentinels; "+
		"only for confirmed leftovers, preview delete target --allow-broken with the exact names", names)
}

type keepReasons map[string]string

func (k keepReasons) add(name, reason string) {
	if k[name] != "" {
		k[name] += ", "
	}
	k[name] += reason
}

// applyRetentionPolicy selects the complement of the union of all keep rules.
// Unlike recovery deletion, an incomplete catalog is never safe to prune.
func (p *DeletionPlan) applyRetentionPolicy(policy RetentionPolicy, now time.Time) error {
	if err := p.validateGraph(true); err != nil {
		return err
	}
	ordered := slices.Sorted(maps.Keys(p.Backups))
	slices.SortStableFunc(ordered, func(a, b string) int { return p.Backups[b].FinishTime.Compare(p.Backups[a].FinishTime) })
	keep := keepReasons{}
	var ordinary []string
	for _, name := range ordered {
		b := p.Backups[name]
		if b.Problem != nil {
			return fmt.Errorf("cannot evaluate %s: %w", b.Name, b.Problem)
		}
		if !b.ProtectionKnown || !b.DependenciesKnown {
			return fmt.Errorf("unknown protection or dependencies for %s", b.Name)
		}
		if b.FinishTime.IsZero() {
			return fmt.Errorf("missing finish time for %s", b.Name)
		}
		if b.FinishTime.After(now) {
			return fmt.Errorf("backup %s finished at %s, after policy evaluation time %s", b.Name, b.FinishTime.UTC(), now.UTC())
		}
		if b.Permanent {
			keep[b.Name] = "permanent"
		} else {
			ordinary = append(ordinary, b.Name)
		}
	}
	if err := policy.selectOrdinary(p, ordinary, now, keep); err != nil {
		return err
	}

	// Every kept delta needs its entire parent chain, including permanent deltas.
	p.includePolicyAncestors(keep, ordered)
	p.Selected = map[string]bool{}
	for _, name := range ordered {
		if reason := keep[name]; reason != "" {
			p.Details = append(p.Details, "KEEP "+name+" ("+reason+")")
		} else {
			p.Selected[name] = true
			p.Details = append(p.Details, "DELETE "+name)
		}
	}
	return nil
}

func (p *DeletionPlan) includePolicyAncestors(keep keepReasons, ordered []string) {
	for _, name := range ordered {
		if keep[name] == "" {
			continue
		}
		for parent := p.Backups[name].Parent; parent != "" && keep[parent] == ""; parent = p.Backups[parent].Parent {
			keep[parent] = "ancestor of " + name
		}
	}
}

// ordinary is sorted by decreasing finish time, with name as a stable tie breaker.
func (p RetentionPolicy) selectOrdinary(plan *DeletionPlan, ordinary []string,
	now time.Time, keep keepReasons) error {
	if len(ordinary) == 0 {
		return fmt.Errorf("no non-permanent backup for forward recovery")
	}
	backups := plan.Backups
	keepSince := func(edge time.Time, reason string) {
		for _, name := range ordinary {
			if backups[name].FinishTime.Before(edge) {
				break
			}
			keep.add(name, reason)
		}
	}
	p.keepCounts(plan, ordinary, keepSince)
	if p.within > 0 {
		keepSince(now.Add(-p.within), "within")
	}
	if p.window > 0 {
		edge := now.Add(-p.window)
		anchor := slices.IndexFunc(ordinary, func(name string) bool { return backups[name].FinishTime.Before(edge) })
		if anchor < 0 {
			// All ordinary backups are inside the window. Keep them and still validate their WAL boundaries.
			plan.Warnings = append(plan.Warnings, fmt.Sprintf(
				"recovery_window: no non-permanent backup finished before %s; keeping all backups and WAL", edge.UTC()))
		} else {
			edge = backups[ordinary[anchor]].FinishTime
		}
		keepSince(edge, "recovery_window")
	}
	p.keepCalendar(backups, ordinary, keep)
	if !slices.ContainsFunc(ordinary, func(name string) bool { return keep[name] != "" }) {
		return fmt.Errorf("policy would leave no non-permanent backup")
	}
	return nil
}

func (p RetentionPolicy) keepCounts(plan *DeletionPlan, ordinary []string, keepSince func(time.Time, string)) {
	backups := plan.Backups
	insufficient := func(rule string, have, want int) {
		plan.Warnings = append(plan.Warnings, fmt.Sprintf(
			"retain.%s: only %d of %d required non-permanent backups; keeping all backups and WAL", rule, have, want))
		keepSince(backups[ordinary[len(ordinary)-1]].FinishTime, rule)
	}
	if p.last > len(ordinary) {
		insufficient("last", len(ordinary), p.last)
	} else if p.last > 0 {
		edge := backups[ordinary[p.last-1]].FinishTime
		for _, name := range ordinary[:p.last] {
			if base := backups[name].Base; base != "" && backups[base].FinishTime.Before(edge) {
				edge = backups[base].FinishTime
			}
		}
		keepSince(edge, "last")
	}
	if p.full > 0 {
		remaining := p.full
		for _, name := range ordinary {
			if backups[name].Parent != "" {
				continue
			}
			remaining--
			if remaining == 0 {
				keepSince(backups[name].FinishTime, "full")
				break
			}
		}
		if remaining > 0 {
			insufficient("full", p.full-remaining, p.full)
		}
	}
}

func (p RetentionPolicy) keepCalendar(backups map[string]DeletionBackup, ordinary []string, keep keepReasons) {
	for _, kind := range []string{"daily", "weekly", "monthly", "yearly"} {
		remaining := p.calendar[kind]
		var previous string
		var newest time.Time
		for _, name := range ordinary {
			finish := backups[name].FinishTime
			if finish.Equal(newest) {
				keep.add(name, kind)
				continue
			}
			if remaining == 0 {
				break
			}
			period := policyPeriod(finish.UTC(), kind)
			if period != previous {
				keep.add(name, kind)
				newest = finish
				previous = period
				remaining--
			}
		}
	}
}

func policyPeriod(t time.Time, kind string) string {
	switch kind {
	case "daily":
		return t.Format(time.DateOnly)
	case "weekly":
		year, week := t.ISOWeek()
		return fmt.Sprintf("%d-%02d", year, week)
	case "monthly":
		return t.Format("2006-01")
	default:
		return t.Format("2006")
	}
}
