// Package rules owns the in-memory rule snapshot used by the scanner for every
// log/container decision.
//
// Design contract (see requirements):
//
//   - A rule change is atomic: mode, container filters and log patterns live in
//     a single immutable Snapshot that is published through atomic.Value. A
//     decision either sees the whole old version or the whole new version,
//     never a mix.
//   - Reads are lock-free: the hot path (one decision per log line) takes a
//     pointer load only, so a reload in progress cannot block or slow down log
//     judgement.
//   - A failed reload never removes the last known good snapshot. The failure
//     is recorded in an observable Status while the previous snapshot keeps
//     serving decisions.
package rules

import (
	"regexp"
	"strings"
	"time"
)

// ContainerRuleSet holds the lower-cased container filter values of one mode,
// keyed by filter type (models.ContainerName / Image / ID / Label).
type ContainerRuleSet map[string][]string

// Snapshot is an immutable, point-in-time, self-contained version of every rule
// the scanner needs. Once published a Snapshot is never mutated; a reload builds
// a brand-new one and atomically swaps it in.
type Snapshot struct {
	// Version is strictly incremented for every successfully published
	// snapshot, starting at 1.
	Version uint64

	// Mode is the active container filtering mode (models.Blacklist /
	// models.Whitelist), normalised to lower case.
	Mode string

	// Containers[mode][type] = lower-cased filter values.
	Containers map[string]ContainerRuleSet

	// IncludePatterns[eventType] = compiled include regexes.
	IncludePatterns map[string][]*regexp.Regexp

	// ExcludePatterns are compiled regexes that suppress a notification.
	ExcludePatterns []*regexp.Regexp

	// Fingerprint deterministically represents the raw rule data this snapshot
	// was built from. Equal fingerprints mean equal effective rules, which lets
	// the poller skip redundant publishes.
	Fingerprint string
}

// containersFor returns the rule set for the snapshot's active mode, or nil.
func (s *Snapshot) containersFor() ContainerRuleSet {
	if s == nil {
		return nil
	}
	return s.Containers[s.Mode]
}

// values returns the filter values for a type in the active mode.
func (s *Snapshot) values(t string) []string {
	set := s.containersFor()
	if set == nil {
		return nil
	}
	return set[t]
}

// ShouldIgnoreContainer decides whether a container, described by its
// pre-lower-cased scalar fields and raw label map, must be excluded from
// scanning under this snapshot. Labels are lower-cased lazily during matching
// so the hot path performs no allocation when there are no label filters.
//
// Whitelist mode: ignore unless at least one include entry matches.
// Blacklist mode: ignore when at least one exclude entry matches.
func (s *Snapshot) ShouldIgnoreContainer(name, image, id string, labels map[string]string) bool {
	if s == nil {
		// No rules loaded yet: fail open so scanning is not paralysed.
		return false
	}

	if s.Mode == ModeWhitelist {
		if matchesAny(id, s.values(TypeID), strings.HasPrefix) {
			return false
		}
		if s.anyLabelMatches(labels) {
			return false
		}
		if matchesAny(name, s.values(TypeName), strings.Contains) {
			return false
		}
		if matchesAny(image, s.values(TypeImage), strings.Contains) {
			return false
		}
		return true
	}

	// Blacklist (default).
	if matchesAny(id, s.values(TypeID), strings.HasPrefix) {
		return true
	}
	if s.anyLabelMatches(labels) {
		return true
	}
	if matchesAny(name, s.values(TypeName), strings.Contains) {
		return true
	}
	if matchesAny(image, s.values(TypeImage), strings.Contains) {
		return true
	}
	return false
}

// DetectEventType returns the event type for the line under this snapshot, or
// "" when the line is excluded or matches nothing. The whole decision uses this
// single snapshot, so it can never combine patterns from two rule versions.
func (s *Snapshot) DetectEventType(line string) string {
	if s == nil || line == "" {
		return ""
	}

	for _, re := range s.ExcludePatterns {
		if re.MatchString(line) {
			return ""
		}
	}

	for eventType, patterns := range s.IncludePatterns {
		for _, re := range patterns {
			if re.MatchString(line) {
				return eventType
			}
		}
	}
	return ""
}

// matchesAny reports whether value matches any pattern using matchFn.
func matchesAny(value string, patterns []string, matchFn func(string, string) bool) bool {
	for _, p := range patterns {
		if matchFn(value, p) {
			return true
		}
	}
	return false
}

// anyLabelMatches reports whether a lower-cased "key=value" label matches one
// of the snapshot's active-mode label filters. When there are no label filters
// it returns immediately, so a container without label rules costs nothing.
func (s *Snapshot) anyLabelMatches(labels map[string]string) bool {
	filters := s.values(TypeLabel)
	if len(filters) == 0 || len(labels) == 0 {
		return false
	}
	for key, val := range labels {
		joined := strings.ToLower(key + "=" + val)
		if matchesAny(joined, filters, strings.Contains) {
			return true
		}
	}
	return false
}

// status is the internal reload health state, guarded by Store.statusMu. It is
// never read on the per-log hot path, so a plain mutex is fine.
type status struct {
	loaded              bool
	version             uint64
	lastReloadAt        time.Time
	lastSuccessAt       time.Time
	lastError           string
	consecutiveFailures int
	totalReloads        int
}

// Health is a snapshot of the reload status safe to expose/serialise.
type Health struct {
	Loaded              bool   `json:"loaded"`
	Version             uint64 `json:"version"`
	LastReloadAt        string `json:"last_reload_at"`
	LastSuccessAt       string `json:"last_success_at"`
	LastError           string `json:"last_error,omitempty"`
	ConsecutiveFailures int    `json:"consecutive_failures"`
	TotalReloads        int    `json:"total_reloads"`
}
