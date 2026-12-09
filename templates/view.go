package template

import "time"

// SyncView is the presentation model for the sync status panel on the index
// page. It is mapped from dns.SyncStatus by the API handler so the template
// package does not depend on the dns package.
type SyncView struct {
	Running    bool
	State      string
	Round      uint64
	HasFinish  bool
	FinishedAt time.Time

	Total     int
	Succeeded int
	Failed    int

	Created   int
	Updated   int
	Unchanged int

	SwitchDeleted int
	Purged        int
	Retried       int
}

// FormatFinished renders the completion time in the same layout as the rest
// of the navbar.
func (v SyncView) FormatFinished() string {
	if !v.HasFinish {
		return "—"
	}
	return v.FinishedAt.Format("2006-01-02 15:04:05")
}
