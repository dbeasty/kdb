package storage

import (
	"bytes"

	"github.com/limidus/kdb/go/kdb/codec"
	"github.com/limidus/kdb/go/kdb/document"
)

// DeltaAuthorshipEnvelope is present in every delta record.
type DeltaAuthorshipEnvelope struct {
	Principal     string
	Timestamp     codec.Timestamp
	RightsToken   string
	ClientContext string
}

// DeltaRecord is one commit frame in a delta segment.
type DeltaRecord struct {
	CommitHash      codec.Hash
	NamespaceID     string
	Authorship      DeltaAuthorshipEnvelope
	CommitPayload   []byte
	DocumentPatches []DocumentPatch
}

// DeltaSegmentWriter appends framed commit payloads to a segment.
type DeltaSegmentWriter interface {
	NamespaceID() string
	SegmentID() codec.UUID
	CurrentSizeBytes() int64
	IsSealed() bool
	Append(record DeltaRecord) (int64, error)
	Flush() error
	Seal() (DeltaSegmentRef, error)
}

// DeltaCommitStreamer is an optional capability of a DeltaSegmentReader:
// it hands a segment's commits to fn one at a time as they are decoded,
// rather than returning all of them at once.
//
// DeltaSegmentReader.ReadAll materializes a whole segment - every version
// of every document it records - and returns them as DeltaRecords, which
// carry the commit as re-encoded payload bytes. A caller that wanted
// commits back therefore paid three full materializations of the segment:
// the decode inside ReadAll, the re-encode into the record, and its own
// decode of that payload. Replay, which reads every segment a namespace
// has ever written, paid it over the whole history at once.
//
// Implementations that can stream should; callers should type-assert for
// this and fall back to ReadAll, so a reader that cannot stream still
// works. *delta.DefaultReader implements it.
// DeltaPayloadReader hands back a commit's payload bytes exactly as framed in the log - the
// commit's canonical encoding, whose SHA-256 is its hash - without decoding them. A host serving a
// peer puts them in a pack as they are (peersync's forwarded payloads).
type DeltaPayloadReader interface {
	// ReadPayloadAt calls fn with the decompressed payload of the frame at frameOffset. The
	// payload is valid only during the call.
	ReadPayloadAt(segment DeltaSegmentRef, frameOffset int64, fn func(payload []byte) error) error
}

// DeltaHashStreamer streams a segment's commit hashes and frame offsets, past damaged frames,
// without decoding the commits (each hash is the SHA-256 of the frame's payload).
type DeltaHashStreamer interface {
	StreamCommitHashesPastDamage(segment DeltaSegmentRef, fn func(hash codec.Hash, frameOffset int64) error) error
}

type DeltaCommitStreamer interface {
	// StreamCommits hands each commit in segment to fn along with the byte
	// offset of the frame it came from. The offset is what lets a caller
	// build an index now and come back for one commit later without
	// re-reading the rest; callers that just want the commits ignore it.
	StreamCommits(segment DeltaSegmentRef, fn func(commit document.Commit, frameOffset int64) error) error
	// ReadCommitAt decodes the single commit framed at frameOffset, an
	// offset a previous StreamCommits reported for this same segment.
	ReadCommitAt(segment DeltaSegmentRef, frameOffset int64) (document.Commit, error)
}

// DeltaTailReader is implemented by readers that can read what has been appended to the segment
// this process is writing, past an offset an earlier read ended at, without listing or rescanning
// the segment: what an index of the log needs to catch up with the newest commits in time
// proportional to them rather than to the segment.
type DeltaTailReader interface {
	// StreamCommitsSince hands fn each commit framed in segment seq from fromOffset (a frame
	// boundary: 0, or an end this method returned) to the end of what has been appended, with
	// its frame offset, and returns that end. ok is false - and nothing fn saw may be kept -
	// when seq is not being appended to by this process, or what follows fromOffset is not a
	// clean run of whole frames; the caller then falls back to a full listing and scan.
	StreamCommitsSince(seq, fromOffset int64, fn func(commit document.Commit, frameOffset int64) error) (end int64, ok bool, err error)
}

// DeltaPayloadStreamer is implemented by readers that can walk a segment's frames one at a time,
// handing over each decompressed CommitPayload (valid only during fn) rather than a decoded
// commit. It stops quietly at a frame it cannot read whole and intact; see
// delta.DefaultReader.StreamFramePayloads.
type DeltaPayloadStreamer interface {
	StreamFramePayloads(segment DeltaSegmentRef, fn func(payload []byte, frameOffset int64) error) error
}

// DeltaDocumentReader is implemented by readers that can read one document's writes out of a
// framed commit without decoding the whole commit - the cold point read. fn sees the patch of each
// write of docID in the commit at frameOffset, in operation order, until it returns false; the
// patch is borrowed and valid only during the call. A frame that is damaged or will not parse is
// an error, as it is for ReadCommitAt.
type DeltaDocumentReader interface {
	ReadDocumentAt(segment DeltaSegmentRef, frameOffset int64, docID codec.UUID, fn func(patch, value []byte) bool) error
}

// DeltaSegmentSequencer reports the sequence number of the segment a
// writer is currently appending to. Everything below it is sealed and can
// never gain another commit, which is what lets a checkpoint say "segments
// up to here are fully accounted for" - see embed.saveCheckpoint.
type DeltaSegmentSequencer interface {
	SequenceNumber() int64
}

// DeltaSegmentReader reads sealed delta segments.
// DeltaSegmentSequenceLister is implemented by readers that can list segment sequence numbers
// from names alone, without scanning any segment - for callers that need only the lowest or
// highest.
type DeltaSegmentSequenceLister interface {
	SegmentSequences() ([]int64, error)
}

// DeltaSegmentRangeLister is implemented by readers that can list only the segments after a
// sequence number, scanning nothing below it - for a replay that resumes from a checkpoint.
type DeltaSegmentRangeLister interface {
	ListSegmentsAfter(afterSequence int64) ([]DeltaSegmentRef, error)
}

// DeltaSegmentStamper is implemented by readers that can stamp a segment by sequence number
// without reading it (see SegmentStamp). ok is false when the segment cannot be vouched for.
type DeltaSegmentStamper interface {
	StampSegment(sequence int64) (stamp SegmentStamp, ok bool, err error)
}

// DeltaFingerprintMemo is implemented by readers that remember a segment's fingerprint - its
// readable size and last commit - under the stamp it had, so a checkpoint can fingerprint an
// unchanged segment without reading it. A fingerprint is returned only while the segment's stamp
// is still the one it was remembered under.
type DeltaFingerprintMemo interface {
	RememberFingerprint(sequence int64, stamp SegmentStamp, sizeBytes int64, lastCommit codec.Hash)
	RememberedFingerprint(sequence int64) (stamp SegmentStamp, sizeBytes int64, lastCommit codec.Hash, ok bool)
	// SegmentRef scans one segment (through the reader's scan cache), as ListSegments would.
	SegmentRef(sequence int64) (*DeltaSegmentRef, error)
}

type DeltaSegmentReader interface {
	NamespaceID() string
	ReadAll(segment DeltaSegmentRef) ([]DeltaRecord, error)
	ReadRange(segment DeltaSegmentRef, sinceCommit, untilCommit codec.Hash) ([]DeltaRecord, error)
	ListSegments() ([]DeltaSegmentRef, error)
}

func deltaRecordEqual(a, b DeltaRecord) bool {
	if a.CommitHash != b.CommitHash || a.NamespaceID != b.NamespaceID {
		return false
	}
	if a.Authorship != b.Authorship {
		return false
	}
	if !bytes.Equal(a.CommitPayload, b.CommitPayload) {
		return false
	}
	if len(a.DocumentPatches) != len(b.DocumentPatches) {
		return false
	}
	for i := range a.DocumentPatches {
		pa, pb := a.DocumentPatches[i], b.DocumentPatches[i]
		if pa.DocID != pb.DocID {
			return false
		}
		if !documentEqual(pa.Before, pb.Before) || !documentEqual(pa.After, pb.After) {
			return false
		}
		if !hashPtrEqual(pa.ContentHashAfter, pb.ContentHashAfter) {
			return false
		}
	}
	return true
}

func documentEqual(a, b *document.Document) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return a.ID == b.ID && a.JSON == b.JSON
}

func hashPtrEqual(a, b *codec.Hash) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return *a == *b
}
