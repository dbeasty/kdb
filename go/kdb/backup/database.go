package backup

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/limidus/kdb/go/kdb/codec"
	"github.com/limidus/kdb/go/kdb/storage"
)

// DatabaseManifestFormatVersion is the format version of a database manifest.
const DatabaseManifestFormatVersion = 1

// DatabaseEntry names one namespace's backup within a database backup.
type DatabaseEntry struct {
	NamespaceID string `json:"namespaceId"`
	BackupID    string `json:"backupId"`
}

// DatabaseManifest groups the per-namespace backups taken together under one directory lock into
// a single restorable unit.
//
// This is what a data root with several namespaces needs and a root with one never did. Before
// namespaces could share a root, "the database" and "the namespace" were the same thing, so a
// backup of one was a backup of everything and there was nothing to group. Now that nine
// namespaces sit under one lock, backing them up one at a time gives nine manifests from nine
// different instants - each internally consistent, none consistent with the others - and no
// record of which nine belong together. This is that record: the set, and the instant.
//
// The consistency it claims is exactly the lock's. Create takes the data root's exclusive
// maintenance lock for the whole pass (see embed.LockDataDir), so no writer can advance any
// namespace while it runs, and every namespace in the manifest is captured as of the same
// quiesced moment.
type DatabaseManifest struct {
	FormatVersion int    `json:"formatVersion"`
	BackupID      string `json:"backupId"`
	CreatedAt     string `json:"createdAt"`
	// DataRoot is recorded for provenance only; a restore may target any directory.
	DataRoot string          `json:"dataRoot"`
	Entries  []DatabaseEntry `json:"entries"`
	// Txn is the data root's cross-namespace transaction state (backup/txn.go), empty for a root
	// that never ran a cross-namespace transaction. Absent from manifests written before it
	// existed, which read as having none.
	Txn []TxnFile `json:"txn,omitempty"`
}

// DatabaseManifestKey is the object key a database manifest lives at. Deliberately outside the
// "backups/<namespace>/" prefix that per-namespace manifests use, so listing a namespace's
// backups never turns one of these up.
func DatabaseManifestKey(backupID string) string {
	return "database-backups/" + backupID + "/manifest.json"
}

// CreateDatabase backs up every namespace in namespaces from shim into store and writes the
// database manifest that groups them.
//
// The manifest is written last, and only if every namespace succeeded: a half-written database
// backup that still produced a manifest would be indistinguishable from a complete one at
// restore time. A failure part-way leaves the per-namespace backups that did complete - they are
// individually valid and cost nothing to leave - but no manifest claiming they are a database.
//
// bases, when non-nil, maps a namespace id to the backup id to take an incremental against.
//
// dataRoot's cross-namespace transaction state is backed up with the namespaces (see txn.go);
// RestoreTxnState puts it back.
//
// The caller is responsible for holding the data root's lock across this call. It is not taken
// here because the tooling that calls it needs the same lock for the enumeration that produced
// `namespaces` in the first place - taking it twice would be a second, weaker instant.
func CreateDatabase(
	shim storage.PlatformIOShim, namespaces []string, store ObjectStore, dataRoot string, bases map[string]string,
) (*DatabaseManifest, error) {
	if len(namespaces) == 0 {
		return nil, fmt.Errorf("kdb: no namespaces to back up")
	}
	id, err := codec.RandomUUID()
	if err != nil {
		return nil, err
	}
	m := &DatabaseManifest{
		FormatVersion: DatabaseManifestFormatVersion,
		BackupID:      id.String(),
		CreatedAt:     time.Now().UTC().Format(time.RFC3339),
		DataRoot:      dataRoot,
	}
	ordered := append([]string(nil), namespaces...)
	sort.Strings(ordered)
	for _, ns := range ordered {
		nsManifest, err := Create(shim, ns, store, bases[ns])
		if err != nil {
			return nil, fmt.Errorf("backing up %s: %w", ns, err)
		}
		m.Entries = append(m.Entries, DatabaseEntry{NamespaceID: ns, BackupID: nsManifest.BackupID})
	}
	// With the namespaces, under the same lock: the decisions describe exactly the parts those
	// logs hold.
	txn, err := backupTxnState(store, m.BackupID, dataRoot)
	if err != nil {
		return nil, fmt.Errorf("backing up cross-namespace transaction state: %w", err)
	}
	m.Txn = txn
	body, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return nil, err
	}
	if err := store.Put(context.Background(), DatabaseManifestKey(m.BackupID), body); err != nil {
		return nil, err
	}
	return m, nil
}

// OnlineOptions tunes CreateDatabaseOnline.
type OnlineOptions struct {
	// Heads returns the head commit of every namespace that is open and may be written to, read
	// at one go. A namespace it does not name is taken to be closed, and its log end is read
	// from its files instead. Without it every namespace is read from its files, which finds an
	// instant only on a database that is not being written to.
	Heads func() map[string]codec.Hash
	// Definitions returns a namespace's definitions for its manifest, or nil. Optional.
	Definitions func(namespaceID string) json.RawMessage
	// Attempts is how many times to try for an instant at which nothing moved; 0 means 20.
	Attempts int
}

// ErrNeverQuiet is returned by CreateDatabaseOnline when writes never paused long enough to read
// every namespace's log end at one instant.
var ErrNeverQuiet = errors.New("backup: the database kept changing while its instant was being taken")

// CreateDatabaseOnline is CreateDatabase for a data root that is being served: it takes no lock
// and stops no writer, and still produces namespaces captured as of one instant.
//
// The instant is found, not imposed. Every namespace's position is read, the cross-namespace
// transaction state is copied, and every position is read again. A log only grows, and a head
// only moves when a commit lands, so if nothing moved between the two readings then every
// namespace stood where it was read for the whole time in between - including while the
// transaction state was copied - and that is one instant they all shared. If anything moved, the
// attempt is thrown away and made again.
//
// What makes this work on a busy database is that an open namespace's position is its head
// commit (OnlineOptions.Heads), which takes no time to read: the two readings are microseconds
// apart, so they agree unless a commit landed in exactly that gap, and a retry settles it. A
// database written to without any gap at all still gets ErrNeverQuiet rather than a backup whose
// parts were never simultaneous.
//
// After the instant is settled the copying takes as long as it takes, with writers running: each
// namespace is backed up to its cut (CreateOptions.Cut), so what is written meanwhile is left out.
//
// A namespace with no log yet has nothing to back up and is reported in skipped, not in the
// manifest.
func CreateDatabaseOnline(
	shim storage.PlatformIOShim, namespaces []string, store ObjectStore, dataRoot string, opts OnlineOptions,
) (m *DatabaseManifest, skipped []string, err error) {
	if len(namespaces) == 0 {
		return nil, nil, fmt.Errorf("kdb: no namespaces to back up")
	}
	id, err := codec.RandomUUID()
	if err != nil {
		return nil, nil, err
	}
	ordered := append([]string(nil), namespaces...)
	sort.Strings(ordered)
	attempts := opts.Attempts
	if attempts <= 0 {
		attempts = 20
	}
	var zero codec.Hash
	openHeads := func() map[string]codec.Hash {
		out := map[string]codec.Hash{}
		if opts.Heads == nil {
			return out
		}
		for ns, h := range opts.Heads() {
			if h != zero {
				out[ns] = h
			}
		}
		return out
	}
	// closedCuts reads, from its files, the log end of every namespace not among open.
	closedCuts := func(open map[string]codec.Hash) (map[string]Cut, error) {
		cuts := map[string]Cut{}
		for _, ns := range ordered {
			if _, isOpen := open[ns]; isOpen {
				continue
			}
			cut, ok, err := CaptureCut(shim, ns)
			if err != nil {
				return nil, fmt.Errorf("reading the end of %s: %w", ns, err)
			}
			if ok {
				cuts[ns] = cut
			}
		}
		return cuts, nil
	}
	var cuts map[string]Cut
	var txn []TxnFile
	for attempt := 1; ; attempt++ {
		// The slow readings go on the outside and the instant ones on the inside, so the spans
		// over which each namespace is known not to have moved all contain the middle.
		open := openHeads()
		closedBefore, err := closedCuts(open)
		if err != nil {
			return nil, nil, err
		}
		headsBefore := openHeads()
		if txn, err = backupTxnState(store, id.String(), dataRoot); err != nil {
			return nil, nil, fmt.Errorf("backing up cross-namespace transaction state: %w", err)
		}
		headsAfter := openHeads()
		closedAfter, err := closedCuts(open)
		if err != nil {
			return nil, nil, err
		}
		if sameHeads(open, headsBefore) && sameHeads(headsBefore, headsAfter) && sameCuts(closedBefore, closedAfter) {
			cuts = closedAfter
			for ns, h := range headsAfter {
				cuts[ns] = Cut{Head: h, ByHead: true}
			}
			break
		}
		if attempt >= attempts {
			return nil, nil, ErrNeverQuiet
		}
		time.Sleep(time.Duration(attempt) * time.Millisecond)
	}

	m = &DatabaseManifest{
		FormatVersion: DatabaseManifestFormatVersion,
		BackupID:      id.String(),
		CreatedAt:     time.Now().UTC().Format(time.RFC3339),
		DataRoot:      dataRoot,
		Txn:           txn,
	}
	for _, ns := range ordered {
		cut, ok := cuts[ns]
		if !ok {
			skipped = append(skipped, ns)
			continue
		}
		create := CreateOptions{Cut: &cut}
		if opts.Definitions != nil {
			create.Definitions = opts.Definitions(ns)
		}
		nsManifest, err := CreateWithOptions(shim, ns, store, "", create)
		if errors.Is(err, ErrNoLog) {
			// Open, so it has a head, but nothing has been written to it: nothing to back up.
			skipped = append(skipped, ns)
			continue
		}
		if err != nil {
			return nil, nil, fmt.Errorf("backing up %s: %w", ns, err)
		}
		m.Entries = append(m.Entries, DatabaseEntry{NamespaceID: ns, BackupID: nsManifest.BackupID})
	}
	if len(m.Entries) == 0 {
		return nil, skipped, fmt.Errorf("kdb: no namespace has anything to back up yet")
	}
	body, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return nil, nil, err
	}
	// Last, as in CreateDatabase: the manifest is what makes these backups a database backup.
	if err := store.Put(context.Background(), DatabaseManifestKey(m.BackupID), body); err != nil {
		return nil, nil, err
	}
	return m, skipped, nil
}

func sameHeads(a, b map[string]codec.Hash) bool {
	if len(a) != len(b) {
		return false
	}
	for ns, h := range a {
		if other, ok := b[ns]; !ok || other != h {
			return false
		}
	}
	return true
}

func sameCuts(a, b map[string]Cut) bool {
	if len(a) != len(b) {
		return false
	}
	for ns, cut := range a {
		if other, ok := b[ns]; !ok || other != cut {
			return false
		}
	}
	return true
}

// LoadDatabaseManifest reads one database manifest.
func LoadDatabaseManifest(store ObjectStore, backupID string) (*DatabaseManifest, error) {
	body, err := store.Get(context.Background(), DatabaseManifestKey(backupID))
	if err != nil {
		return nil, err
	}
	var m DatabaseManifest
	if err := json.Unmarshal(body, &m); err != nil {
		return nil, err
	}
	if m.FormatVersion != DatabaseManifestFormatVersion {
		return nil, fmt.Errorf("kdb: database manifest %s has format version %d, want %d",
			backupID, m.FormatVersion, DatabaseManifestFormatVersion)
	}
	return &m, nil
}

// ListDatabaseBackups returns every database backup id in store, sorted.
func ListDatabaseBackups(store ObjectStore) ([]string, error) {
	keys, err := store.List(context.Background(), "database-backups/")
	if err != nil {
		return nil, err
	}
	seen := make(map[string]struct{})
	var out []string
	for _, k := range keys {
		rest := strings.TrimPrefix(k, "database-backups/")
		id, _, ok := strings.Cut(rest, "/")
		if !ok || id == "" {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	sort.Strings(out)
	return out, nil
}

// VerifyDatabase verifies every namespace backup a database manifest names. The result is clean
// only if all of them are: a database backup is only as restorable as its worst namespace.
func VerifyDatabase(store ObjectStore, backupID string) (map[string]*VerifyResult, error) {
	m, err := LoadDatabaseManifest(store, backupID)
	if err != nil {
		return nil, err
	}
	out := make(map[string]*VerifyResult, len(m.Entries))
	for _, e := range m.Entries {
		res, err := Verify(store, e.NamespaceID, e.BackupID)
		if err != nil {
			return out, fmt.Errorf("verifying %s: %w", e.NamespaceID, err)
		}
		out[e.NamespaceID] = res
	}
	// The transaction state is part of the database: a damaged decision file is as much a
	// restore failure as a damaged namespace, reported under its own key.
	if problems := verifyTxnState(store, m); len(problems) > 0 {
		out[txnDirName+"/"] = &VerifyResult{BackupID: m.BackupID, Problems: problems}
	}
	return out, nil
}
