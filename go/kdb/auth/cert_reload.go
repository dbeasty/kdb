package auth

import (
	"context"
	"log/slog"
	"os"
	"time"
)

// CertMapPollInterval is how often WatchCertMap looks at --cert-map's modification time and size
// when the caller passes no interval: the longest a deny written to the file waits before it takes
// effect without a SIGHUP.
const CertMapPollInterval = 2 * time.Second

// WatchCertMap keeps p in step with the --cert-map file at path until ctx ends. It reloads when
// the file's modification time or size changes (polled every interval) and whenever reload
// delivers - the service wires SIGHUP to it. A reload that fails (unreadable file, bad JSON, a
// principal mode left with no principals) is logged and changes nothing: the map in force stays.
// Logs carry counts, never the fingerprints.
func WatchCertMap(ctx context.Context, p *CertPolicy, path string, interval time.Duration, reload <-chan struct{}, log *slog.Logger) {
	if p == nil || path == "" {
		return
	}
	if interval <= 0 {
		interval = CertMapPollInterval
	}
	if log == nil {
		log = slog.Default()
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	apply := func(why string) {
		change, err := p.ReloadFile(path)
		if err != nil {
			log.Error("kdb: --cert-map reload failed; the previous map stays in force", "trigger", why, "err", err)
			return
		}
		if why == "start" && change.DenyAdded+change.DenyRemoved+change.PrincipalsChanged == 0 {
			return // the file the caller loaded, unchanged: nothing worth a log line
		}
		log.Info("kdb: --cert-map reloaded", "trigger", why, "principals", change.Principals,
			"principals_changed", change.PrincipalsChanged, "denied", change.Denied,
			"deny_added", change.DenyAdded, "deny_removed", change.DenyRemoved)
	}
	// Stamp first, then read once: an edit made between the caller's own load and this stamp
	// would otherwise go unnoticed until the file changed again.
	last, statErr := statCertMap(path)
	if statErr == nil {
		apply("start")
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-reload:
			// A signal re-reads unconditionally, and resyncs the stamp so the poll does not
			// reload the same contents a second time.
			last, statErr = statCertMap(path)
			apply("signal")
		case <-ticker.C:
			cur, err := statCertMap(path)
			if err != nil {
				if statErr == nil {
					log.Error("kdb: --cert-map is unreadable; the previous map stays in force", "err", err)
				}
				statErr = err
				continue
			}
			if statErr == nil && cur.mod.Equal(last.mod) && cur.size == last.size {
				continue
			}
			last, statErr = cur, nil
			apply("file change")
		}
	}
}

type certMapStamp struct {
	mod  time.Time
	size int64
}

func statCertMap(path string) (certMapStamp, error) {
	fi, err := os.Stat(path)
	if err != nil {
		return certMapStamp{}, err
	}
	return certMapStamp{mod: fi.ModTime(), size: fi.Size()}, nil
}
