package repository

import "context"

// EnsureSigningKeys exposes ensureSigningKeys to the tests, so that they can
// load the signing keys of an archiver that isn't running.
func (a *Archiver) EnsureSigningKeys(ctx context.Context) error {
	return a.ensureSigningKeys(ctx)
}

// StoredArchiveObject is what the tests get to know about a stored object.
type StoredArchiveObject struct {
	Signature string
	Ref       string
	Remove    func(ctx context.Context)
}

// StoreArchiveObject exposes storeArchiveObject to the tests, which is where
// the invariant that nothing is archived unsigned is enforced.
func (a *Archiver) StoreArchiveObject(
	ctx context.Context, key string, v ArchivedObject,
) (*StoredArchiveObject, error) {
	ref, err := a.storeArchiveObject(ctx, key, v)
	if err != nil {
		return nil, err
	}

	return &StoredArchiveObject{
		Signature: ref.Signature,
		Ref:       ref.Ref,
		Remove:    ref.Remove,
	}, nil
}

// ProcessRestores exposes one pass of the restore processing to the tests.
func (a *Archiver) ProcessRestores(ctx context.Context) (bool, error) {
	return a.processRestores(ctx)
}
