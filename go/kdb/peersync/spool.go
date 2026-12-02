package peersync

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"unsafe"

	"github.com/limidus/kdb/go/kdb/wire"
)

// pageSpool stages a paged transfer of documents - a snapshot's pages, a pushed graft's - on disk
// rather than in memory, so a session that has to take in a whole namespace before it can act on
// any of it holds one page at a time, not the namespace.
//
// It is Cassandra's streaming session in miniature: the receiving side of a stream writes what
// arrives to disk as it arrives, and only the step that has to be atomic (here: applying the
// snapshot under the write gate, or verifying a pushed graft's tree) reads it back, in bounded
// batches.
//
// The file is unlinked as soon as it is created where the platform allows it, so a process that
// dies mid-transfer leaves nothing behind to clean up; where it does not (Windows), close removes
// it.
type pageSpool struct {
	f       *os.File
	w       *bufio.Writer
	path    string // non-empty while the file still has a name to remove at close
	size    int64  // bytes written
	docs    int    // records written
	bodyLen int64  // body and value bytes written
}

// spoolBufferBytes is the write and read buffer of a spool: large enough that a page of small
// documents is a handful of syscalls, small enough to be noise next to the page itself.
const spoolBufferBytes = 256 << 10

// newPageSpool creates an empty spool under dir, or the system temporary directory when dir is
// empty.
func newPageSpool(dir string) (*pageSpool, error) {
	if dir == "" {
		dir = os.TempDir()
	} else if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("peer sync: staging directory: %w", err)
	}
	f, err := os.CreateTemp(dir, "kdb-peersync-*.spool")
	if err != nil {
		return nil, fmt.Errorf("peer sync: staging file: %w", err)
	}
	s := &pageSpool{f: f, w: bufio.NewWriterSize(f, spoolBufferBytes), path: f.Name()}
	if os.Remove(f.Name()) == nil {
		s.path = ""
	}
	return s, nil
}

// add appends one document: uvarint(len id) uvarint(len body) uvarint(len value) id body value.
// The file never outlives the process, so its layout is free to change.
func (s *pageSpool) add(docID, body string, value []byte) error {
	var hdr [3 * binary.MaxVarintLen64]byte
	n := binary.PutUvarint(hdr[:], uint64(len(docID)))
	n += binary.PutUvarint(hdr[n:], uint64(len(body)))
	n += binary.PutUvarint(hdr[n:], uint64(len(value)))
	if _, err := s.w.Write(hdr[:n]); err != nil {
		return s.writeErr(err)
	}
	if _, err := s.w.WriteString(docID); err != nil {
		return s.writeErr(err)
	}
	if _, err := s.w.WriteString(body); err != nil {
		return s.writeErr(err)
	}
	if _, err := s.w.Write(value); err != nil {
		return s.writeErr(err)
	}
	s.size += int64(n + len(docID) + len(body) + len(value))
	s.docs++
	s.bodyLen += int64(len(body) + len(value))
	return nil
}

// seal flushes what has been added and lets the write buffer go: for a spool that is complete and
// will only be read from now on, kept open for a while (a sorted run), so that a hundred of them
// do not each hold a write buffer they will never use again.
func (s *pageSpool) seal() error {
	if err := s.w.Flush(); err != nil {
		return s.writeErr(err)
	}
	s.w = nil
	return nil
}

func (s *pageSpool) writeErr(err error) error {
	return fmt.Errorf("peer sync: writing the staging file: %w", err)
}

// each reads the spool back in order, in batches of up to maxBytes of bodies (at least one
// document), stopping after limit documents when limit >= 0.
func (s *pageSpool) each(maxBytes, limit int, fn func(docs []wire.SnapshotDoc) error) error {
	next, err := s.reader(maxBytes, limit)
	if err != nil {
		return err
	}
	for {
		batch, err := next()
		if err != nil {
			return err
		}
		if len(batch) == 0 {
			return nil
		}
		if err := fn(batch); err != nil {
			return err
		}
	}
}

// reader returns a function yielding the spool's documents in order, in batches as each makes
// them; an empty batch means the end. Each batch is a fresh slice the caller may keep.
func (s *pageSpool) reader(maxBytes, limit int) (func() ([]wire.SnapshotDoc, error), error) {
	return s.readerSized(maxBytes, limit, spoolBufferBytes)
}

// readerSized is reader with a read buffer of bufBytes: small for a reader that is one of many
// open at once (a merge of sorted runs).
func (s *pageSpool) readerSized(maxBytes, limit, bufBytes int) (func() ([]wire.SnapshotDoc, error), error) {
	if s.w != nil && s.w.Buffered() > 0 {
		if err := s.w.Flush(); err != nil {
			return nil, s.writeErr(err)
		}
	}
	if maxBytes <= 0 {
		maxBytes = DefaultPageBytes
	}
	r := bufio.NewReaderSize(io.NewSectionReader(s.f, 0, s.size), bufBytes)
	read := 0
	// held is a document read past the end of the previous batch: the one that did not fit.
	var held *wire.SnapshotDoc
	// Each batch is sized like the one before it: batches of one spool are much alike, and
	// growing a fresh slice by doubling for every batch was a third of what reading back cost.
	lastLen := 0
	return func() ([]wire.SnapshotDoc, error) {
		batch := make([]wire.SnapshotDoc, 0, lastLen+1)
		defer func() { lastLen = max(lastLen, len(batch)) }()
		size := 0
		if held != nil {
			batch, size, held = append(batch, *held), len(held.Body)+len(held.Value), nil
		}
		for limit < 0 || read < limit {
			idLen, err := binary.ReadUvarint(r)
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				return nil, s.readErr(err)
			}
			bodyLen, err := binary.ReadUvarint(r)
			if err != nil {
				return nil, s.readErr(err)
			}
			valueLen, err := binary.ReadUvarint(r)
			if err != nil {
				return nil, s.readErr(err)
			}
			buf := make([]byte, idLen+bodyLen+valueLen)
			if _, err := io.ReadFull(r, buf); err != nil {
				return nil, s.readErr(err)
			}
			read++
			// The strings share buf, which nothing writes again: one copy per document, not three.
			d := wire.SnapshotDoc{DocID: unsafe.String(unsafe.SliceData(buf), idLen), Body: unsafe.String(unsafe.SliceData(buf[idLen:]), bodyLen)}
			if valueLen > 0 {
				d.Value = buf[idLen+bodyLen:]
			}
			if len(batch) > 0 && size+len(d.Body)+len(d.Value) > maxBytes {
				held = &d
				return batch, nil
			}
			batch = append(batch, d)
			size += len(d.Body) + len(d.Value)
		}
		return batch, nil
	}, nil
}

func (s *pageSpool) readErr(err error) error {
	return fmt.Errorf("peer sync: reading the staging file back: %w", err)
}

// close releases the spool and its file.
func (s *pageSpool) close() {
	if s == nil || s.f == nil {
		return
	}
	_ = s.f.Close()
	if s.path != "" {
		_ = os.Remove(s.path)
	}
	s.f = nil
}
