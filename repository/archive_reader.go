package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/ttab/elephantine"
	"github.com/ttab/hybridsig/sigchain"
)

type ArchiveReaderOptions struct {
	S3          *s3.Client
	Bucket      string
	SigningKeys *SigningKeySet
}

func NewArchiveReader(opts ArchiveReaderOptions) *ArchiveReader {
	return &ArchiveReader{
		s3:          opts.S3,
		bucket:      opts.Bucket,
		signingKeys: opts.SigningKeys,
	}
}

type ArchiveReader struct {
	s3          *s3.Client
	bucket      string
	signingKeys *SigningKeySet
}

// ReadDeleteManifest reads and verifies a delete manifest from the archive.
func (a *ArchiveReader) ReadDeleteManifest(
	ctx context.Context,
	key string,
) (*DeleteManifest, string, error) {
	var obj DeleteManifest

	sigStr, err := a.fetchAndVerify(
		ctx, key, nil, &obj,
	)
	if err != nil {
		return nil, "", err
	}

	return &obj, sigStr, nil
}

// ReadEvent reads and verifies a archived event from the archive. If
// parentSignature is provided the read version will be verified against it.
func (a *ArchiveReader) ReadEvent(
	ctx context.Context,
	id int64, parentSignature *string,
) (_ *ArchivedEventlogItem, _ string, outErr error) {
	var obj ArchivedEventlogItem

	key := fmt.Sprintf("events/%020d.json", id)

	sigStr, err := a.fetchAndVerify(
		ctx, key, parentSignature, &obj,
	)
	if err != nil {
		return nil, "", err
	}

	return &obj, sigStr, nil
}

// ReadDocumentVersion reads and verifies a document version from the
// archive. If parentSignature is provided the read version will be verified
// against it.
func (a *ArchiveReader) ReadDocumentVersion(
	ctx context.Context,
	key string, parentSignature *string,
) (_ *ArchivedDocumentVersion, _ string, outErr error) {
	var obj ArchivedDocumentVersion

	sigStr, err := a.fetchAndVerify(
		ctx, key, parentSignature, &obj,
	)
	if err != nil {
		return nil, "", err
	}

	return &obj, sigStr, nil
}

// ReadDocumentStatus reads and verifies a document status from the
// archive. If parentSignature is provided the read version will be verified
// against it.
func (a *ArchiveReader) ReadDocumentStatus(
	ctx context.Context,
	key string, parentSignature *string,
) (*ArchivedDocumentStatus, string, error) {
	var obj ArchivedDocumentStatus

	sigStr, err := a.fetchAndVerify(
		ctx, key, parentSignature, &obj,
	)
	if err != nil {
		return nil, "", err
	}

	return &obj, sigStr, nil
}

// RawEvent holds the raw bytes and signature of an archived event.
type RawEvent struct {
	Data      []byte
	Signature string
}

// ReadEventRaw reads the raw bytes and signature of an archived event from S3
// without unmarshaling or verifying. This is used by the batch archiver to
// preserve byte-stability. The signature is the full signature string, so for
// an event with a hybrid signature it is read from the signature sidecar.
func (a *ArchiveReader) ReadEventRaw(
	ctx context.Context, id int64,
) (_ *RawEvent, outErr error) {
	key := fmt.Sprintf("events/%020d.json", id)

	res, err := a.s3.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(a.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return nil, fmt.Errorf(
			"get archive object from S3: %w", err)
	}

	defer elephantine.Close("S3 response body", res.Body, &outErr)

	data, err := io.ReadAll(res.Body)
	if err != nil {
		return nil, fmt.Errorf("read S3 response body: %w", err)
	}

	sigStr := res.Metadata[MetaSignature]

	// A classical signature is passed on as it is, like it always has
	// been. A hybrid ref is replaced with the signature it refers to.
	if isHybridRef(sigStr) {
		_, full, err := a.readSidecar(ctx, key, sigStr)
		if err != nil {
			return nil, err
		}

		sigStr = full
	}

	return &RawEvent{
		Data:      data,
		Signature: sigStr,
	}, nil
}

// ReadRaw reads the raw bytes from an S3 key without signature verification.
func (a *ArchiveReader) ReadRaw(
	ctx context.Context, key string,
) (_ []byte, outErr error) {
	res, err := a.s3.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(a.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return nil, fmt.Errorf("get archive object from S3: %w", err)
	}

	defer func() {
		err := res.Body.Close()
		if err != nil {
			outErr = errors.Join(outErr, fmt.Errorf(
				"close S3 response body: %w", err))
		}
	}()

	data, err := io.ReadAll(res.Body)
	if err != nil {
		return nil, fmt.Errorf("read S3 response body: %w", err)
	}

	return data, nil
}

// ReadGenerationEvents reads archived generation events from S3 starting after
// afterPos, up to limit events.
func (a *ArchiveReader) ReadGenerationEvents(
	ctx context.Context, afterPos int64, limit int32,
) ([]ArchivedGenerationEvent, error) {
	prefix := "generations/events/"

	// The signature sidecars of the events share the prefix, so a page of
	// keys can hold fewer events than keys. Page until we have what was
	// asked for.
	paginator := s3.NewListObjectsV2Paginator(a.s3, &s3.ListObjectsV2Input{
		Bucket:     aws.String(a.bucket),
		Prefix:     aws.String(prefix),
		StartAfter: aws.String(fmt.Sprintf("%s%020d.json", prefix, afterPos)),
		MaxKeys:    aws.Int32(limit),
	})

	var events []ArchivedGenerationEvent

	for paginator.HasMorePages() && len(events) < int(limit) {
		page, err := paginator.NextPage(ctx)
		if err != nil {
			return nil, fmt.Errorf("list generation events: %w", err)
		}

		for _, obj := range page.Contents {
			if len(events) >= int(limit) {
				break
			}

			// The sidecar of the event at afterPos sorts after it,
			// and so do the sidecars of the events we return.
			if IsSignatureSidecar(*obj.Key) {
				continue
			}

			data, rErr := a.ReadRaw(ctx, *obj.Key)
			if rErr != nil {
				return nil, fmt.Errorf("read event %s: %w", *obj.Key, rErr)
			}

			var event ArchivedGenerationEvent

			rErr = json.Unmarshal(data, &event)
			if rErr != nil {
				return nil, fmt.Errorf("unmarshal event %s: %w",
					*obj.Key, rErr)
			}

			events = append(events, event)
		}
	}

	return events, nil
}

// maxSidecarSize bounds what is read from a signature sidecar. A hybrid
// signature string is about 6.4 kB.
const maxSidecarSize = 32 * 1024

// isHybridRef reports whether the signature metadata of an object is the ref
// of a hybrid signature, as opposed to a signature string.
func isHybridRef(meta string) bool {
	_, err := sigchain.Parse(meta)
	if err == nil {
		return false
	}

	_, err = sigchain.Ref(meta)

	return err == nil
}

// readSidecar reads the signature sidecar of the object at key, whose
// signature metadata is the hybrid ref. The sidecar must hold a hybrid
// signature with exactly that ref. A sidecar that is missing or that holds
// anything else is an error: an object that names a hybrid signature can
// never be accepted without it.
func (a *ArchiveReader) readSidecar(
	ctx context.Context, key string, ref string,
) (_ *sigchain.Signature, _ string, outErr error) {
	sidecarKey, err := SignatureSidecarKey(key, ref)
	if err != nil {
		return nil, "", err
	}

	res, err := a.s3.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(a.bucket),
		Key:    aws.String(sidecarKey),
	})
	if err != nil {
		return nil, "", fmt.Errorf(
			"get signature sidecar from S3: %w", err)
	}

	defer elephantine.Close("S3 sidecar response body", res.Body, &outErr)

	data, err := io.ReadAll(io.LimitReader(res.Body, maxSidecarSize+1))
	if err != nil {
		return nil, "", fmt.Errorf("read signature sidecar: %w", err)
	}

	if len(data) > maxSidecarSize {
		return nil, "", errors.New("signature sidecar is too large")
	}

	full := string(data)

	signature, err := sigchain.Parse(full)
	if err != nil {
		return nil, "", fmt.Errorf("invalid signature sidecar: %w", err)
	}

	if !signature.IsHybrid() || signature.Ref() != ref {
		return nil, "", errors.New(
			"signature sidecar does not match the signature ref of the object")
	}

	return signature, full, nil
}

// resolveSignature returns the signature of the object at key, parsed and as
// the full signature string, given the signature metadata of the object. The
// metadata holds either a classical signature or the ref of a hybrid one,
// whose full string is in the sidecar.
func (a *ArchiveReader) resolveSignature(
	ctx context.Context, key string, meta string,
) (*sigchain.Signature, string, error) {
	signature, err := sigchain.Parse(meta)

	switch {
	case err == nil && signature.IsHybrid():
		// The writer never does this, and S3 wouldn't let it.
		return nil, "", errors.New(
			"invalid object signature: a hybrid signature must be stored in a sidecar")
	case err == nil:
		return signature, meta, nil
	case !isHybridRef(meta):
		return nil, "", fmt.Errorf("invalid object signature: %w", err)
	}

	return a.readSidecar(ctx, key, meta)
}

// fetchAndVerify reads the archive object at key into obj after verifying
// it, and returns its full signature string.
//
// It verifies, in this order: that the signature was made by a known signing
// key of the type the signature needs, that the content is what was signed,
// that the key was valid when the object was archived, and, when
// parentSignature is given, that the object names it as its parent. An
// object names its parent by ref, so parentSignature can be either the
// signature of the parent or its ref.
func (a *ArchiveReader) fetchAndVerify(
	ctx context.Context,
	key string, parentSignature *string, obj ArchivedObject,
) (_ string, outErr error) {
	res, err := a.s3.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(a.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return "", fmt.Errorf(
			"get archive object from S3: %w", err)
	}

	defer elephantine.Close("S3 response body", res.Body, &outErr)

	signature, sigStr, err := a.resolveSignature(
		ctx, key, res.Metadata[MetaSignature])
	if err != nil {
		return "", err
	}

	signingKey := a.signingKeys.GetKeyByID(signature.KeyID)
	if signingKey == nil {
		return "", errors.New("unknown signing key")
	}

	err = signature.Verify(signingKey.Spec)
	if err != nil {
		return "", fmt.Errorf("verify signature: %w", err)
	}

	// The signature is over the object exactly as stored (v1), so the
	// digest is checked against everything we were given, not against what
	// the JSON decoder cared to consume.
	if signature.Version != sigchain.VersionV1 {
		return "", fmt.Errorf(
			"unsupported signature version %q for an archive object",
			signature.Version)
	}

	body, err := io.ReadAll(res.Body)
	if err != nil {
		return "", fmt.Errorf("read archived object: %w", err)
	}

	err = signature.CheckContent(body)
	if err != nil {
		return "", errors.New("object does not match the signature")
	}

	err = json.Unmarshal(body, &obj)
	if err != nil {
		return "", fmt.Errorf(
			"unmarshal archived object: %w", err)
	}

	if !signingKey.UsableAt(obj.GetArchivedTime()) {
		return "", errors.New(
			"signing key was not valid at the time of archiving")
	}

	if parentSignature != nil {
		parentRef, err := SignatureRef(*parentSignature)
		if err != nil {
			return "", fmt.Errorf("parent signature: %w", err)
		}

		if obj.GetParentSignature() != parentRef {
			return "", errors.New("parent signature mismatch")
		}
	}

	return sigStr, nil
}
