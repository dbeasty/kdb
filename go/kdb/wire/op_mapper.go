package wire

import (
	"fmt"

	"github.com/limidus/kdb/go/kdb/codec"
	"github.com/limidus/kdb/go/kdb/document"
)

func opToDto(op document.Op) opDto {
	switch o := op.(type) {
	case document.WriteOp:
		id := o.DocID.String()
		return opDto{Kind: "write", DocID: &id, Patch: &o.Patch, Replace: o.Replace, Value: o.Value, ValueMode: valueModeName(o.ValueMode)}
	case document.DeleteOp:
		id := o.DocID.String()
		return opDto{Kind: "delete", DocID: &id}
	case document.FileWriteOp:
		h := o.BlobHash.Hex()
		return opDto{Kind: "fileWrite", Path: &o.Path, BlobHashHex: &h}
	case document.SchemaMigrationOp:
		id := o.MigrationID.String()
		return opDto{Kind: "schemaMigration", MigrationID: &id, MigrationPayload: &o.MigrationPayload}
	case document.AttachmentPutOp:
		id, att, name, scheme := o.DocID.String(), o.AttachmentID.String(), o.Name, int(o.Scheme)
		h, size, mime := o.ContentHash.Hex(), o.Size, o.Mime
		return opDto{Kind: "attachmentPut", DocID: &id, AttachmentID: &att, Name: &name, Scheme: &scheme,
			BlobHashHex: &h, Size: &size, Mime: &mime}
	case document.AttachmentDeleteOp:
		id, att := o.DocID.String(), o.AttachmentID.String()
		return opDto{Kind: "attachmentDelete", DocID: &id, AttachmentID: &att}
	default:
		return opDto{Kind: "unknown"}
	}
}

func opFromDto(d opDto) (document.Op, error) {
	switch d.Kind {
	case "write":
		if d.DocID == nil || d.Patch == nil {
			return nil, fmt.Errorf("write missing fields")
		}
		id, err := codec.UUIDFromString(*d.DocID)
		if err != nil {
			return nil, err
		}
		mode, err := valueModeFromName(d.ValueMode)
		if err != nil {
			return nil, err
		}
		return document.WriteOp{DocID: id, Patch: *d.Patch, Replace: d.Replace, Value: document.NormalizeValue(d.Value), ValueMode: mode}, nil
	case "delete":
		if d.DocID == nil {
			return nil, fmt.Errorf("delete missing docId")
		}
		id, err := codec.UUIDFromString(*d.DocID)
		if err != nil {
			return nil, err
		}
		return document.DeleteOp{DocID: id}, nil
	case "fileWrite":
		if d.Path == nil || d.BlobHashHex == nil {
			return nil, fmt.Errorf("fileWrite missing fields")
		}
		h, err := codec.HashFromHex(*d.BlobHashHex)
		if err != nil {
			return nil, err
		}
		return document.FileWriteOp{Path: *d.Path, BlobHash: h}, nil
	case "schemaMigration":
		if d.MigrationID == nil || d.MigrationPayload == nil {
			return nil, fmt.Errorf("schemaMigration missing fields")
		}
		id, err := codec.UUIDFromString(*d.MigrationID)
		if err != nil {
			return nil, err
		}
		return document.SchemaMigrationOp{MigrationID: id, MigrationPayload: *d.MigrationPayload}, nil
	case "attachmentPut":
		if d.DocID == nil || d.AttachmentID == nil || d.Name == nil || d.Scheme == nil || d.BlobHashHex == nil || d.Size == nil || d.Mime == nil {
			return nil, fmt.Errorf("attachmentPut missing fields")
		}
		id, err := codec.UUIDFromString(*d.DocID)
		if err != nil {
			return nil, err
		}
		att, err := codec.UUIDFromString(*d.AttachmentID)
		if err != nil {
			return nil, err
		}
		h, err := codec.HashFromHex(*d.BlobHashHex)
		if err != nil {
			return nil, err
		}
		if *d.Size < 0 || *d.Scheme < 0 || *d.Scheme > 255 {
			return nil, fmt.Errorf("attachmentPut size or scheme out of range")
		}
		return document.AttachmentPutOp{DocID: id, AttachmentID: att, Name: *d.Name, Scheme: byte(*d.Scheme),
			ContentHash: h, Size: *d.Size, Mime: *d.Mime}, nil
	case "attachmentDelete":
		if d.DocID == nil || d.AttachmentID == nil {
			return nil, fmt.Errorf("attachmentDelete missing fields")
		}
		id, err := codec.UUIDFromString(*d.DocID)
		if err != nil {
			return nil, err
		}
		att, err := codec.UUIDFromString(*d.AttachmentID)
		if err != nil {
			return nil, err
		}
		return document.AttachmentDeleteOp{DocID: id, AttachmentID: att}, nil
	default:
		return nil, fmt.Errorf("unknown op kind: %s", d.Kind)
	}
}

func hintToDto(h IndexHint) indexHintDto {
	return indexHintDto{
		IndexID:       h.IndexID.String(),
		FieldName:     h.FieldName,
		IndexType:     h.IndexType,
		Action:        h.Action,
		DocID:         h.DocID.String(),
		Key:           h.Key,
		CommitHashHex: h.CommitHash.Hex(),
	}
}

func hintFromDto(d indexHintDto) (IndexHint, error) {
	indexID, err := codec.UUIDFromString(d.IndexID)
	if err != nil {
		return IndexHint{}, err
	}
	docID, err := codec.UUIDFromString(d.DocID)
	if err != nil {
		return IndexHint{}, err
	}
	commitHash, err := codec.HashFromHex(d.CommitHashHex)
	if err != nil {
		return IndexHint{}, err
	}
	return IndexHint{
		IndexID:    indexID,
		FieldName:  d.FieldName,
		IndexType:  d.IndexType,
		Action:     d.Action,
		DocID:      docID,
		Key:        d.Key,
		CommitHash: commitHash,
	}, nil
}

// valueModeName is a write's ValueMode on the wire: "" (keep), "set" or "clear".
func valueModeName(m document.ValueMode) string {
	switch m {
	case document.ValueSet:
		return "set"
	case document.ValueClear:
		return "clear"
	default:
		return ""
	}
}

// valueModeFromName is valueModeName's strict inverse: a mode this build does not know is an
// error, never a silent keep, since a dropped "set" or "clear" would leave the old secret in place.
func valueModeFromName(s string) (document.ValueMode, error) {
	switch s {
	case "":
		return document.ValueKeep, nil
	case "set":
		return document.ValueSet, nil
	case "clear":
		return document.ValueClear, nil
	default:
		return 0, fmt.Errorf("unknown value mode %q", s)
	}
}
