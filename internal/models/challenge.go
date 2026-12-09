package models

import (
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// ConsumedChallenge tracks used challenge tokens to prevent replay attacks.
type ConsumedChallenge struct {
	ID         int64     `gorm:"primaryKey;autoIncrement"`
	Challenge  string    `gorm:"not null;uniqueIndex;size:256"`
	APIKeyID   int64     `gorm:"not null;index"`
	ExpiresAt  time.Time `gorm:"not null"`
	ConsumedAt time.Time `gorm:"not null;autoCreateTime"`
}

// IsConsumed reports whether a challenge has already been redeemed.
//
// It is a plain read, so it must never gate a redemption on its own: two
// concurrent callers can both see false and both proceed. ClaimConsumed is the
// primitive that decides who wins.
func IsConsumed(db *gorm.DB, challenge string) (bool, error) {
	var count int64
	err := db.Model(&ConsumedChallenge{}).Where("challenge = ?", challenge).Count(&count).Error
	return count > 0, err
}

// ClaimConsumed atomically records the challenge as consumed and reports
// whether this call won the race.
//
// The unique index on Challenge is the arbiter, not a preceding read: a
// check-then-insert leaves a window in which every concurrent submission of
// one payload sees "not consumed" and goes on to succeed. Here the insert
// itself decides — the first one to commit changes a row and gets true; every
// later one collides on the unique index and gets false, so a payload can
// redeem exactly one success however many requests carry it at once.
//
// DoNothing: true translates to INSERT OR IGNORE (SQLite) / ON DUPLICATE KEY
// UPDATE <pk>=<pk> (MySQL), so a duplicate is not an error; the affected-row
// count is what distinguishes the winner from the losers on both. On SQLite a
// changed insert reports 1 and an ignored one 0. On MySQL the self-assignment
// changes nothing, so the default (CLIENT_FOUND_ROWS off) driver reports 1 for
// the insert and 0 for the duplicate; a DSN that sets clientFoundRows=true
// would make a duplicate report 1 too and defeat this — such a DSN must not be
// used with GateCHA. (The SQLite pool is capped at one connection, so its
// claims serialise at the driver; the unique index is still what decides, as
// it does across MySQL's pool.)
func ClaimConsumed(db *gorm.DB, challenge string, apiKeyID int64, expiresAt time.Time) (bool, error) {
	res := db.Clauses(clause.OnConflict{DoNothing: true}).
		Create(&ConsumedChallenge{
			Challenge: challenge,
			APIKeyID:  apiKeyID,
			// Normalize to UTC: SQLite compares datetimes as strings, so a local
			// timezone offset would break the expires_at < now comparison in
			// CleanupExpired on non-UTC servers.
			ExpiresAt: expiresAt.UTC(),
		})
	if res.Error != nil {
		return false, res.Error
	}
	return res.RowsAffected > 0, nil
}

// MarkConsumed records the challenge as consumed, ignoring a duplicate. It is
// the non-atomic form kept for callers that do not need to know whether they
// won; redemption in the verify path must use ClaimConsumed.
func MarkConsumed(db *gorm.DB, challenge string, apiKeyID int64, expiresAt time.Time) error {
	_, err := ClaimConsumed(db, challenge, apiKeyID, expiresAt)
	return err
}

func CleanupExpired(db *gorm.DB) (int64, error) {
	result := db.Where("expires_at < ?", time.Now().UTC()).Delete(&ConsumedChallenge{})
	return result.RowsAffected, result.Error
}
