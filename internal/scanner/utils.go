package scanner

import (
	"strings"

	"github.com/ilyxenc/rattle/internal/docker"
	"github.com/ilyxenc/rattle/internal/rules"
)

// cleanLine trims extra spaces, invisible characters, and line breaks
func cleanLine(line string) string {
	line = strings.TrimRight(line, " \t\r\n ​ ") // Trailing junk
	return strings.TrimLeft(line, " \t ​ ")      // Leading junk
}

// shouldIgnoreWithSnapshot decides whether a container is excluded under one
// specific immutable snapshot. Scalar fields are normalised to lower case here
// so the rules package stays free of Docker-specific types; labels are passed
// through and normalised lazily inside the snapshot check.
//
// Matching logic:
//   - Whitelist mode: the container is ignored unless it matches at least one
//     include entry (ID prefix, label, name or image).
//   - Blacklist mode: the container is ignored if it matches any exclude entry.
func shouldIgnoreWithSnapshot(snap *rules.Snapshot, ci docker.ContainerInfo) bool {
	return snap.ShouldIgnoreContainer(
		strings.ToLower(ci.Name),
		strings.ToLower(ci.Image),
		strings.ToLower(ci.ID),
		ci.Labels,
	)
}
