package dns

import (
	"context"
	"log/slog"
	"strings"

	"github.com/Tarow/dockdns/internal/config"
	"github.com/Tarow/dockdns/internal/constants"
)

// syncZone runs the convergent round for one zone:
//
//  1. plan the deduplicated desired records (CNAME/A/AAAA exclusive);
//  2. remove contradictory old-type records for switched names FIRST, so a
//     CNAME and address record can never coexist and providers do not reject
//     the new write due to a conflicting existing record;
//  3. reconcile every desired key exactly once (Get/List comparison then
//     Create or Update); one failure never stops the other records;
//  4. run the failure-gated purge: unknown records are only deleted after a
//     fresh post-sync listing confirms they are still not configured, and
//     records belonging to a domain with any failed operation are preserved.
func (h *Handler) syncZone(
	ctx context.Context,
	zone string,
	provider Provider,
	domains []config.DomainRecord,
	pendingKeys map[string]struct{},
	report *RoundReport,
) ZoneReport {
	zr := ZoneReport{Zone: zone, Domains: len(domains)}

	targets, _, names := buildPlan(zone, domains, h.DnsCfg)
	zr.Targets = len(targets)
	report.TargetCount += len(targets)

	// domainOK tracks per-name convergence. A name is purge-eligible only when
	// every operation for it (type-switch deletes + desired writes) succeeded.
	domainOK := make(map[string]bool, len(names))
	for _, name := range names {
		domainOK[name] = true
	}

	// Snapshot existing records once. A failed List degrades to per-key Get
	// during reconciliation and disables the snapshot-based switch lookup.
	snapshot, listErr := provider.List()
	var existing map[RecordKey]Record
	if listErr != nil {
		slog.Error("failed to list existing records, using per-record lookup", "zone", zone, "error", listErr)
	} else {
		existing = indexRecords(zone, snapshot)
	}

	// 2. Type-switch cleanup: delete records of the mode we are moving away
	// from before writing the new mode. These deletes are unconditional even
	// when purgeUnknown is disabled.
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			report.Interrupted = true
			return zr
		}
		domain := firstDomainByName(domains, name)
		h.removeContradictoryRecords(ctx, zone, provider, domain, name, existing, domainOK, report, &zr)
	}

	// 3. Reconcile desired targets. The flat plan is already deduplicated by
	// key, so each (name, type) is written at most once in this round.
	for i := range targets {
		if err := ctx.Err(); err != nil {
			report.Interrupted = true
			return zr
		}

		pt := targets[i]
		if _, wasPending := pendingKeys[pt.Key.String()]; wasPending {
			report.Retried++
		}

		outcome, failure := h.reconcileTarget(ctx, provider, pt, existing)
		switch outcome {
		case reconcileUnchanged:
			zr.Unchanged++
			report.Unchanged++
			zr.Succeeded++
			report.Succeeded++
		case reconcileCreated:
			zr.Created++
			report.Created++
			zr.Succeeded++
			report.Succeeded++
			slog.Info("Successfully created new record",
				"zone", zone, "name", pt.Record.Name, "content", pt.Record.Content,
				"type", pt.Record.Type, "ttl", pt.Record.TTL, "proxied", pt.Record.Proxied,
				"comment", pt.Record.Comment)
		case reconcileUpdated:
			zr.Updated++
			report.Updated++
			zr.Succeeded++
			report.Succeeded++
			slog.Info("Successfully updated record",
				"zone", zone, "name", pt.Record.Name, "content", pt.Record.Content,
				"type", pt.Record.Type, "ttl", pt.Record.TTL, "proxied", pt.Record.Proxied,
				"comment", pt.Record.Comment)
		case reconcileFailed:
			zr.Failed++
			report.Failed++
			report.Failures = append(report.Failures, failure)
			domainOK[pt.Key.Name] = false
			slog.Error("failed to reconcile record",
				"zone", zone, "name", pt.Key.Name, "type", pt.Key.Type,
				"phase", failure.Phase, "error", failure.Error)
		}
	}

	// 4. Gated purge of unknown records.
	if h.DnsCfg.PurgeUnknown {
		if err := ctx.Err(); err != nil {
			report.Interrupted = true
			return zr
		}
		h.purgeUnknownRecordsGated(ctx, zone, provider, domains, names, domainOK, report, &zr)
	}

	return zr
}

type reconcileOutcome int

const (
	reconcileUnchanged reconcileOutcome = iota
	reconcileCreated
	reconcileUpdated
	reconcileFailed
)

// reconcileTarget compares the desired record against the provider state and
// performs at most one Create or Update. It never retries internally: a failed
// key is collected into the round failure set and retried by the next round's
// idempotent reconciliation.
func (h *Handler) reconcileTarget(
	ctx context.Context,
	provider Provider,
	pt plannedTarget,
	existing map[RecordKey]Record,
) (reconcileOutcome, FailureInfo) {
	desired := pt.Record

	var current Record
	haveCurrent := false
	if existing != nil {
		if rec, ok := existing[pt.Key]; ok {
			current = rec
			haveCurrent = true
		}
	} else {
		rec, err := provider.Get(pt.Key.Name, pt.Key.Type)
		if err != nil {
			return reconcileFailed, FailureInfo{
				Zone: pt.Key.Zone, Name: pt.Key.Name, Type: pt.Key.Type,
				Phase: "get", Error: err.Error(),
			}
		}
		if rec.ID != "" {
			current = rec
			haveCurrent = true
		}
	}

	if haveCurrent && isEqual(current, pt.Domain, pt.Key.Type) {
		slog.Debug("No change detected, skipping update", "name", pt.Key.Name, "type", pt.Key.Type)
		return reconcileUnchanged, FailureInfo{}
	}

	if !haveCurrent || current.ID == "" {
		created, err := provider.Create(desired)
		if err != nil {
			return reconcileFailed, FailureInfo{
				Zone: pt.Key.Zone, Name: pt.Key.Name, Type: pt.Key.Type,
				Phase: "create", Error: err.Error(),
			}
		}
		// Remember the server-assigned identity so later phases and retries in
		// the same process observe the created record rather than duplicating it.
		if existing != nil && created.ID != "" {
			createdKey := RecordKey{Zone: pt.Key.Zone, Name: normalizeName(created.Name), Type: created.Type}
			existing[createdKey] = created
		}
		return reconcileCreated, FailureInfo{}
	}

	desired.ID = current.ID
	updated, err := provider.Update(desired)
	if err != nil {
		return reconcileFailed, FailureInfo{
			Zone: pt.Key.Zone, Name: pt.Key.Name, Type: pt.Key.Type,
			Phase: "update", Error: err.Error(),
		}
	}
	if existing != nil {
		updatedKey := RecordKey{Zone: pt.Key.Zone, Name: normalizeName(updated.Name), Type: updated.Type}
		existing[updatedKey] = updated
	}
	return reconcileUpdated, FailureInfo{}
}

// removeContradictoryRecords deletes the record types that must not coexist
// with the domain's configured mode for the same name. Failures are recorded
// against the name so the purge gate protects it.
func (h *Handler) removeContradictoryRecords(
	ctx context.Context,
	zone string,
	provider Provider,
	domain config.DomainRecord,
	name string,
	existing map[RecordKey]Record,
	domainOK map[string]bool,
	report *RoundReport,
	zr *ZoneReport,
) {
	contradictoryTypes := contradictoryTypes(domain)
	for _, recordType := range contradictoryTypes {
		if err := ctx.Err(); err != nil {
			report.Interrupted = true
			return
		}

		rec, found := h.lookupExisting(zone, name, recordType, existing, provider)
		if !found || rec.ID == "" {
			continue
		}

		if err := provider.Delete(rec); err != nil {
			domainOK[name] = false
			zr.Failed++
			report.Failed++
			report.Failures = append(report.Failures, FailureInfo{
				Zone: zone, Name: name, Type: recordType,
				Phase: "switch-delete", Error: err.Error(),
			})
			slog.Error("failed to remove contradictory record during type switch",
				"zone", zone, "name", name, "type", recordType, "error", err)
			continue
		}

		zr.SwitchDeleted++
		report.SwitchDeleted++
		slog.Info("removed contradictory record for type switch",
			"zone", zone, "name", name, "type", recordType, "id", rec.ID)
	}
}

// contradictoryTypes returns the record types that are forbidden for a name
// under the domain's configured mode:
//   - CNAME mode -> any existing A/AAAA must be removed;
//   - address mode -> any existing CNAME must be removed.
func contradictoryTypes(domain config.DomainRecord) []string {
	if strings.TrimSpace(domain.CName) != "" {
		return []string{constants.RecordTypeA, constants.RecordTypeAAAA}
	}
	return []string{constants.RecordTypeCNAME}
}

func (h *Handler) lookupExisting(
	zone, name, recordType string,
	existing map[RecordKey]Record,
	provider Provider,
) (Record, bool) {
	key := RecordKey{Zone: zone, Name: name, Type: recordType}
	if existing != nil {
		rec, ok := existing[key]
		return rec, ok
	}
	rec, err := provider.Get(name, recordType)
	if err != nil {
		slog.Error("failed to fetch contradictory record", "zone", zone, "name", name, "type", recordType, "error", err)
		return Record{}, false
	}
	if rec.ID == "" {
		return Record{}, false
	}
	return rec, true
}

// purgeUnknownRecordsGated replaces the old unconditional purge. It takes a
// fresh listing AFTER the write/switch phase and only deletes records that:
//   - are not covered by the configuration's type slots for their name, and
//   - belong to a configured name whose whole round succeeded (per-domain
//     failure barrier), or to a name absent from the configuration entirely.
func (h *Handler) purgeUnknownRecordsGated(
	ctx context.Context,
	zone string,
	provider Provider,
	domains []config.DomainRecord,
	names []string,
	domainOK map[string]bool,
	report *RoundReport,
	zr *ZoneReport,
) {
	// Fresh post-sync confirmation: never purge from the pre-write snapshot.
	existingRecords, err := provider.List()
	if err != nil {
		zr.Failed++
		report.Failed++
		report.Failures = append(report.Failures, FailureInfo{
			Zone: zone, Phase: "purge-list", Error: err.Error(),
		})
		slog.Error("failed to fetch existing records, skipping purge", "zone", zone, "error", err)
		return
	}

	configuredByName := make(map[string]config.DomainRecord, len(names))
	for _, d := range domains {
		n := nameKey(d.Name)
		if _, exists := configuredByName[n]; !exists {
			configuredByName[n] = d
		}
	}

	for _, record := range existingRecords {
		if err := ctx.Err(); err != nil {
			report.Interrupted = true
			return
		}

		recName := normalizeName(record.Name)
		recNameKey := nameKey(record.Name)

		// Covered by a configured type slot (same containment rules as the
		// historical containsRecord, including the enable flags and the
		// CNAME exclusivity)? Then it is ours to keep.
		if isConfiguredRecord(configuredByName, recNameKey, record.Type, h.DnsCfg) {
			continue
		}

		// Per-domain failure barrier: if this name is configured and any of its
		// operations failed this round, preserve all of its records. This is
		// the barrier that prevents a timeout-ambiguous Create from being
		// removed by the cleanup that follows it.
		if _, configured := configuredByName[recNameKey]; configured {
			if !domainOK[recName] {
				slog.Warn("skipping purge for domain with failed sync operations",
					"zone", zone, "name", recName, "type", record.Type)
				continue
			}
		}

		if err := provider.Delete(record); err != nil {
			zr.Failed++
			report.Failed++
			report.Failures = append(report.Failures, FailureInfo{
				Zone: zone, Name: recName, Type: record.Type,
				Phase: "purge-delete", Error: err.Error(),
			})
			slog.Error("failed to purge record", "name", recName, "type", record.Type, "error", err)
			continue
		}

		zr.Purged++
		report.Purged++
		slog.Info("successfully purged unknown record", "zone", zone, "name", recName, "type", record.Type)
	}
}

// isConfiguredRecord reports whether a provider record is a configured type
// slot for its name. The rules mirror containsRecord but use normalized names.
func isConfiguredRecord(
	configuredByName map[string]config.DomainRecord,
	recNameKey string,
	recordType string,
	dnsCfg config.DNS,
) bool {
	domain, ok := configuredByName[recNameKey]
	if !ok {
		return false
	}
	if strings.TrimSpace(domain.CName) != "" {
		return recordType == constants.RecordTypeCNAME
	}
	if dnsCfg.EnableIP4 && recordType == constants.RecordTypeA {
		return true
	}
	if dnsCfg.EnableIP6 && recordType == constants.RecordTypeAAAA {
		return true
	}
	return false
}

func firstDomainByName(domains []config.DomainRecord, name string) config.DomainRecord {
	for _, d := range domains {
		if normalizeName(d.Name) == name {
			return d
		}
	}
	return config.DomainRecord{Name: name}
}
