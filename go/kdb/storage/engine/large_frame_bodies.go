package engine

import (
	"bytes"
	"github.com/limidus/kdb/go/kdb/codec"
	"github.com/limidus/kdb/go/kdb/document"
	"github.com/limidus/kdb/go/kdb/storage"
)

// Bodies of large commits, filed by value (qtask production plan U4).
//
// The objects strategy files a location record per version - "in segment S, the frame at
// offset O" - and a cold read follows it: read the frame, decompress it, pick the version out.
// That is the right trade for an ordinary commit of a few documents. It is the wrong one for a
// bulk write: a migration's import commits hold hundreds of documents in one multi-megabyte
// frame, the frame cache cannot hold frames that size, and every later read of any one of
// those documents decompressed the whole frame again (a 200-document page read cost 200 frame
// decompressions; 98% of the CPU of a qtask task list).
//
// So a commit whose bodies add up to StorageEngineConfig.LargeCommitBodyBytes files each body
// itself under its content hash - the record shape documentFromObject has always accepted -
// and a cold read finds the document alone, one SSTable block, no frame. Versions filed by
// location before this (or by a replay, which files locations) are re-filed by value the first
// time a read meets their large frame: that read decompresses the frame once and files every
// version in it, so the frame is never decompressed for them again.
//
// Correctness never rests on this. Every record is checked against the content hash it is
// filed under, and a missing record falls back to the location or the scan as before.
//
// The decision is per version, as Cassandra bounds a read by its compressed chunk (16 KiB by
// default) rather than by the file: a version is filed by value when what a read through its
// frame decompresses besides the version itself reaches the threshold, however large the version
// is. A read pays that excess every time; filing by value pays one second copy once. It used to
// be one absolute test on the commit - bodies adding up to 64 KiB - and qtask's import, which
// splits its commits at 64 KiB of bodies, landed every commit just under it: every later read of
// one of its documents decompressed (and CRC-ed) a ~64 KiB frame, 52% of kdb-service's CPU under
// qtask's mixed workload. (A version-relative ratio was tried as well and kept qtask's tasks -
// four to six 12 KiB documents per import commit - on their frames, for the same cost.)

// filedByValue reports whether a version in a frame holding rest bytes of other bodies besides it
// is filed by value. rest counts bodies only - what fileBodiesOfLargeCommit sums when the commit is
// logged - never the payload's encoding around them, so a commit, a cold read of its frame and
// RefileVersions all reach the same verdict for the same version.
func filedByValue(rest, threshold int64) bool {
	return rest >= threshold
}

// fileBodiesOfLargeCommit files the records of a commit's changed versions when their bodies add
// up to the large-commit threshold - by value for every version filedByValue picks, by location
// for the rest - and reports whether it did (the caller files locations otherwise). Bodies come
// from docsByHash, which pins every version until its commit is logged, so all of them are found;
// one that is not makes the whole commit fall back to locations.
func (e *ServerEngine) fileBodiesOfLargeCommit(changed []TreeChange, segmentSeq, frameOffset int64) bool {
	threshold := e.config.ResolvedLargeCommitBodyBytes()
	if threshold <= 0 || e.memTable == nil || e.HistoryStrategy() != storage.HistoryStrategyObjects {
		return false
	}
	docs := make([]document.Document, len(changed))
	var total int64
	for i, c := range changed {
		d, ok := e.docsByHash.Get(c.ContentHash)
		if !ok {
			return false
		}
		docs[i] = d
		total += int64(document.BodyLen(len(d.JSON), len(d.Value)))
	}
	if total < threshold {
		return false
	}
	filed := 0
	for i, c := range changed {
		// What a read of this version through the frame would decompress besides the version
		// itself. A commit of one large document costs its reader nothing extra: it keeps its
		// location, and the log stays its only copy.
		own := int64(document.BodyLen(len(docs[i].JSON), len(docs[i].Value)))
		if !filedByValue(total-own, threshold) {
			e.putDocumentLocation(c.ContentHash, segmentSeq, frameOffset)
			continue
		}
		e.memTable.Put(c.ContentHash, document.EncodeBody(docs[i]))
		filed++
	}
	e.largeCommitBodies.Add(int64(filed))
	return true
}

// documentFromLargeFrame reads a version through its location record when the frame it points
// at is large, and files every version in that frame by value on the way. handled=false leaves
// the read to documentFromLog: a small frame, or a reader that cannot hand over the payload.
func (e *ServerEngine) documentFromLargeFrame(docID codec.UUID, contentHash codec.Hash, segmentSeq, frameOffset int64) (doc document.Document, found, handled bool) {
	threshold := e.config.ResolvedLargeCommitBodyBytes()
	if threshold <= 0 {
		return document.Document{}, false, false
	}
	dr := e.frameReads.Load()
	if dr == nil {
		return document.Document{}, false, false
	}
	pr, ok := dr.reader.(storage.DeltaPayloadReader)
	if !ok {
		return document.Document{}, false, false
	}
	hasher := contentHashers.Get().(*document.ContentHasher)
	defer contentHashers.Put(hasher)
	err := pr.ReadPayloadAt(storage.DeltaSegmentRef{NamespaceID: dr.namespaceID, SequenceNumber: segmentSeq}, frameOffset, func(payload []byte) error {
		total := frameBodyBytes(payload)
		large := total >= threshold
		return document.ScanAllCommitWrites(payload, func(id codec.UUID, patch, value []byte) bool {
			own := int64(document.BodyLen(len(patch), len(value)))
			if large && !filedByValue(total-own, threshold) {
				// The frame is not much more than this version: reading it through the frame
				// costs about what it costs by value, so it keeps its location (and its single
				// copy).
				if id == docID && !found && hasher.HashBytes(id, patch, value) == contentHash {
					doc, found = documentFromPatch(docID, string(patch), bytes.Clone(value)), true
				}
				return true
			}
			if !large && (found || id != docID) {
				// A small frame is read as before: only the version asked for is hashed.
				return !found
			}
			h := hasher.HashBytes(id, patch, value)
			if !found && id == docID && h == contentHash {
				doc, found = documentFromPatch(docID, string(patch), bytes.Clone(value)), true
			}
			if large {
				// Copied: patch and value alias the payload, which the frame cache recycles.
				e.memTable.Put(h, document.AppendBody(nil, patch, value))
				e.largeFrameRefiled.Add(1)
			}
			return true
		})
	})
	if err != nil {
		return document.Document{}, false, false
	}
	return doc, found, true
}

// LargeCommitBodiesFiled is how many versions were filed by value when their commit was written,
// and LargeFrameBodiesRefiled how many were re-filed by value by a cold read that met their large
// frame. For tests and reporting.
func (e *ServerEngine) LargeCommitBodiesFiled() int64  { return e.largeCommitBodies.Load() }
func (e *ServerEngine) LargeFrameBodiesRefiled() int64 { return e.largeFrameRefiled.Load() }

// FilingThresholdBytes is the version-filing threshold in force (see
// storage.StorageEngineConfig.ResolvedLargeCommitBodyBytes), 0 when nothing is filed by value.
func (e *ServerEngine) FilingThresholdBytes() int64 { return e.config.ResolvedLargeCommitBodyBytes() }

// frameBodyBytes is the size of every write's body in a commit payload: the total
// fileBodiesOfLargeCommit takes for the commit, measured from its frame.
func frameBodyBytes(payload []byte) int64 {
	var total int64
	_ = document.ScanAllCommitWrites(payload, func(_ codec.UUID, patch, value []byte) bool {
		total += int64(document.BodyLen(len(patch), len(value)))
		return true
	})
	return total
}
