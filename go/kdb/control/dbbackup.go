package control

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/limidus/kdb/go/kdb/auth"
	"github.com/limidus/kdb/go/kdb/backup"
	"github.com/limidus/kdb/go/kdb/codec"
	"github.com/limidus/kdb/go/kdb/embed"
)

// Whole-database backups.
//
// A namespace backup (recovery.go) is of one namespace at one moment. A database with several
// namespaces backed up one after another gets several moments, and an application that writes an
// order to one namespace and takes stock from another can be restored to a state it was never in.
// A database backup is every namespace as of one instant, under one id, restorable as a unit:
//
//	kdb-inspect restore --database-backup-id ID --from-backup DIR --out NEW_DATA_DIR
//
// It is taken while the database is served, without pausing writers (backup.CreateDatabaseOnline
// says how the instant is found).

// POST /v1/backups/database - back the whole database up as of one instant.
func (s *Server) handleCreateDatabaseBackup(w http.ResponseWriter, _ *http.Request, principal auth.Principal) {
	if !s.opts.AllowWrites {
		writeError(w, http.StatusForbidden, "read_only",
			"this control plane is read-only; start the service with --control-write")
		return
	}
	store, dir, err := s.backupStore()
	if err != nil {
		writeError(w, http.StatusNotImplemented, "backups_unconfigured", err.Error())
		return
	}
	root := dataRootFor(s.opts.Runtime)
	if root == "" {
		writeError(w, http.StatusBadRequest, "not_file_backed",
			"this database is in memory; there is nothing on disk to back up")
		return
	}
	namespaces, err := embed.ListNamespaces(root)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "list_failed", err.Error())
		return
	}
	shim, err := openShim(root)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "shim_failed", err.Error())
		return
	}
	started := s.opts.Now()
	meta := s.opts.Runtime.Meta
	src := s.namespaces()
	m, skipped, err := backup.CreateDatabaseOnline(shim, namespaces, store, root, backup.OnlineOptions{
		// The namespaces this process has open are the ones that can be written to; each is
		// captured by its head. The rest are on disk only and are read from their files.
		Heads: func() map[string]codec.Hash {
			heads := map[string]codec.Hash{}
			for _, id := range src.Namespaces() {
				rt, ok := src.Runtime(id)
				if !ok || rt.Runtime == nil || rt.Runtime.DAG == nil || dataRootFor(rt) != root {
					continue
				}
				if h, err := rt.Runtime.DAG.Head(); err == nil {
					heads[id] = h
				}
			}
			return heads
		},
		// Each namespace's definitions go with it, as in a namespace backup. Best effort.
		Definitions: func(ns string) json.RawMessage {
			if meta == nil {
				return nil
			}
			defs, err := meta.View(func(n string) bool { return n == ns })
			if err != nil || len(defs) == 0 {
				return nil
			}
			raw, _ := json.Marshal(defs)
			return raw
		},
	})
	if err != nil {
		var damaged *backup.DamagedSegmentError
		switch {
		case errors.Is(err, backup.ErrNeverQuiet):
			writeError(w, http.StatusConflict, "too_busy",
				"could not read every namespace at one instant: writes never paused for long enough. "+
					"A backup whose namespaces were never simultaneous would be of a state the database "+
					"was never in, so none was made. Try again when writes are quieter")
		case errors.As(err, &damaged):
			s.logf("kdb: control: database backup refused: %v", err)
			writeErrorWithDetail(w, http.StatusConflict, "segment_damaged", err.Error(), map[string]any{
				"namespace": damaged.NamespaceID, "segment": damaged.Sequence, "offset": damaged.Offset,
			})
		default:
			writeError(w, http.StatusServiceUnavailable, "backup_failed", err.Error())
		}
		return
	}
	s.logf("kdb: control: %s backed up the database (%d namespaces) as %s", principal.ID, len(m.Entries), m.BackupID)
	if skipped == nil {
		skipped = []string{}
	}
	writeJSON(w, http.StatusCreated, map[string]any{
		"backupId": m.BackupID, "directory": dir, "createdAt": m.CreatedAt,
		"namespaces": m.Entries, "skippedEmpty": skipped,
		"elapsedMs": msOf(s.opts.Now().Sub(started)),
		"restoreWith": "kdb-inspect restore --database-backup-id " + m.BackupID +
			" --from-backup " + dir + " --out NEW_DATA_DIR",
		"note": "Every namespace is captured as of one instant; writes made while the files were " +
			"being copied are not in it. Verify it before relying on it.",
	})
}

// GET /v1/backups/database - the database backups in the backup directory, newest first.
func (s *Server) handleListDatabaseBackups(w http.ResponseWriter, _ *http.Request, _ auth.Principal) {
	store, dir, err := s.backupStore()
	if err != nil {
		writeError(w, http.StatusNotImplemented, "backups_unconfigured", err.Error())
		return
	}
	ids, err := backup.ListDatabaseBackups(store)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "list_failed", err.Error())
		return
	}
	type row struct {
		BackupID   string                 `json:"backupId"`
		CreatedAt  string                 `json:"createdAt,omitempty"`
		Namespaces []backup.DatabaseEntry `json:"namespaces"`
		Problem    string                 `json:"problem,omitempty"`
	}
	rows := make([]row, 0, len(ids))
	for _, id := range ids {
		m, err := backup.LoadDatabaseManifest(store, id)
		if err != nil {
			rows = append(rows, row{BackupID: id, Namespaces: []backup.DatabaseEntry{}, Problem: err.Error()})
			continue
		}
		rows = append(rows, row{BackupID: id, CreatedAt: m.CreatedAt, Namespaces: m.Entries})
	}
	// Ids are random, so order by when each was made.
	for i := 1; i < len(rows); i++ {
		for j := i; j > 0 && rows[j].CreatedAt > rows[j-1].CreatedAt; j-- {
			rows[j], rows[j-1] = rows[j-1], rows[j]
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"directory": dir, "backups": rows})
}

// POST /v1/backups/database/{id}/verify - re-read and re-hash every object the backup names.
func (s *Server) handleVerifyDatabaseBackup(w http.ResponseWriter, r *http.Request, _ auth.Principal) {
	store, _, err := s.backupStore()
	if err != nil {
		writeError(w, http.StatusNotImplemented, "backups_unconfigured", err.Error())
		return
	}
	id := r.PathValue("id")
	if _, err := backup.LoadDatabaseManifest(store, id); err != nil {
		writeError(w, http.StatusNotFound, "unknown_backup", "no database backup "+id+": "+err.Error())
		return
	}
	results, err := backup.VerifyDatabase(store, id)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "verify_failed", err.Error())
		return
	}
	clean, objects := true, 0
	problems := map[string][]string{}
	for ns, res := range results {
		objects += res.Objects
		if !res.Clean() {
			clean = false
			problems[ns] = res.Problems
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"backupId": id, "clean": clean, "namespaces": len(results), "objects": objects, "problems": problems,
	})
}
