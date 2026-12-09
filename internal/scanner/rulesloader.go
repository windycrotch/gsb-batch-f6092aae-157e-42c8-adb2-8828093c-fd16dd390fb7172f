package scanner

import (
	"database/sql"
	"errors"

	"github.com/ilyxenc/rattle/internal/database"
	"github.com/ilyxenc/rattle/internal/models"
	"github.com/ilyxenc/rattle/internal/rules"
	"gorm.io/gorm"
)

// dbRuleLoader implements rules.Loader against the PostgreSQL database.
//
// All three rule groups (filtering mode, container filters, log matching
// rules) are read inside one read-only transaction, so a single reload always
// reflects one consistent database commit and can never combine rows from two
// different rule versions.
type dbRuleLoader struct{}

// newDBRuleLoader constructs the production loader.
func newDBRuleLoader() rules.Loader {
	return &dbRuleLoader{}
}

// Load reads the full rule set in one database transaction.
func (l *dbRuleLoader) Load() (rules.RawRules, error) {
	var out rules.RawRules

	err := database.DB.Transaction(func(tx *gorm.DB) error {
		var mode models.Mode
		if err := tx.First(&mode).Error; err != nil {
			// An absent mode row is not fatal: fall back to blacklist below.
			if !errors.Is(err, gorm.ErrRecordNotFound) {
				return err
			}
			out.Mode = models.Blacklist
		} else {
			out.Mode = mode.Value
		}

		var containers []models.Container
		if err := tx.Find(&containers).Error; err != nil {
			return err
		}
		out.Containers = make([]rules.RawContainerRow, 0, len(containers))
		for _, c := range containers {
			out.Containers = append(out.Containers, rules.RawContainerRow{
				Type:  c.Type,
				Value: c.Value,
				Mode:  c.Mode,
			})
		}

		var logs []models.LogExclusion
		if err := tx.Find(&logs).Error; err != nil {
			return err
		}
		out.Logs = make([]rules.RawLogRule, 0, len(logs))
		for _, lg := range logs {
			out.Logs = append(out.Logs, rules.RawLogRule{
				Pattern:   lg.Pattern,
				MatchType: lg.MatchType,
				EventType: lg.EventType,
			})
		}

		return nil
	}, &sql.TxOptions{ReadOnly: true})

	return out, err
}
