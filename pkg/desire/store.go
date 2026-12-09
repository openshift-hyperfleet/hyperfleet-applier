package desire

import (
	"context"
	"errors"
	"strings"
)

// Sentinel errors returned by SpecStore and StatusStore operations.
var (
	// ErrNotFound is returned when a desire doesn't exist.
	ErrNotFound = errors.New("desire: not found")

	// ErrAlreadyExists is returned when attempting to create a desire that already exists.
	ErrAlreadyExists = errors.New("desire: already exists")

	// ErrVersionConflict is returned when a write or delete includes a stale version.
	ErrVersionConflict = errors.New("desire: version conflict")

	// ErrAborted is returned when a concurrent mutation prevented the write; refresh and retry.
	ErrAborted = errors.New("desire: aborted")

	// ErrOwnerConflict is returned when a write or delete is attempted by a different owner.
	ErrOwnerConflict = errors.New("desire: owner conflict")

	// ErrDeletePending is returned when attempting to create an ApplyDesire
	// while a DeleteDesire is active for the same resource.
	ErrDeletePending = errors.New("desire: apply rejected, delete is pending for this resource")
)

// PrefixSelector specifies which desires to match in a prefix-based delete operation.
// Type, Namespace, and Name are matched exactly; Group and Resource are matched
// by prefix. Empty fields match any value.
type PrefixSelector struct {
	// Type is the desire type to delete (TypeApply, TypeDelete, or TypeRead).
	// If empty (unset), all types are matched.
	Type DesireType
	// Group is matched as a prefix of the API group; empty matches any group.
	Group string
	// Resource is matched as a prefix of the resource type (e.g., "configmaps"); empty matches any resource.
	Resource string
	// Namespace is matched exactly; empty matches any namespace.
	Namespace string
	// Name is matched exactly; empty matches any name.
	Name string
}

// Matches reports whether id matches this selector.
func (sel PrefixSelector) Matches(id Identity) bool {
	if sel.Type != "" && id.Type != sel.Type {
		return false
	}
	if sel.Group != "" && !strings.HasPrefix(id.Group, sel.Group) {
		return false
	}
	if sel.Resource != "" && !strings.HasPrefix(id.Resource, sel.Resource) {
		return false
	}
	if sel.Namespace != "" && id.Namespace != sel.Namespace {
		return false
	}
	if sel.Name != "" && id.Name != sel.Name {
		return false
	}
	return true
}

// SpecStore manages desire specs.
// Apply, Delete, and Read are separate records keyed by full Identity.
type SpecStore interface {
	// CreateApplyDesire creates an ApplyDesire.
	// Returns ErrOwnerConflict if any existing sibling has a different owner,
	// ErrDeletePending for an active DeleteDesire, or ErrAlreadyExists if the
	// ApplyDesire exists.
	// A confirmed delete is atomically replaced by the new apply.
	CreateApplyDesire(ctx context.Context, d ApplyDesire) (ApplyDesire, error)

	// GetApplyDesire retrieves a previously created ApplyDesire.
	// Returns ErrNotFound if no ApplyDesire exists for the identity,
	// including when it names a desire of another type.
	GetApplyDesire(ctx context.Context, id Identity) (ApplyDesire, error)

	// UpdateApplyDesireSpec updates the Spec of an ApplyDesire and preserves
	// existing Status. Generation advances only when the desired JSON value
	// changes; equivalent JSON (ignoring whitespace and object key order) keeps
	// the same Generation. Every accepted update advances the CAS Version.
	// The owner argument is checked against the record's Owner; it does not
	// change ownership.
	// Requires exact Version match; returns ErrVersionConflict if stale.
	// Returns ErrNotFound if no ApplyDesire exists for the identity,
	// including when it names a desire of another type.
	// Returns ErrOwnerConflict if called by a different owner.
	UpdateApplyDesireSpec(
		ctx context.Context, id Identity, spec ApplySpec, owner string, version int64,
	) (ApplyDesire, error)

	// DeleteApplyDesire removes an ApplyDesire.
	// Requires exact Version match and owner.
	// Returns ErrNotFound if no ApplyDesire exists for the identity,
	// including when it names a desire of another type.
	DeleteApplyDesire(ctx context.Context, id Identity, owner string, version int64) error

	// CreateDeleteDesire creates a DeleteDesire and removes any sibling
	// ApplyDesire for the same target.
	// Returns ErrOwnerConflict if any existing sibling has a different owner, or
	// ErrAlreadyExists if the DeleteDesire exists.
	CreateDeleteDesire(ctx context.Context, d DeleteDesire) (DeleteDesire, error)

	// GetDeleteDesire retrieves a previously created DeleteDesire.
	// Returns ErrNotFound if no DeleteDesire exists for the identity,
	// including when it names a desire of another type.
	GetDeleteDesire(ctx context.Context, id Identity) (DeleteDesire, error)

	// DeleteDeleteDesire removes a DeleteDesire.
	// Requires exact Version match and owner.
	// Returns ErrNotFound if no DeleteDesire exists for the identity,
	// including when it names a desire of another type.
	DeleteDeleteDesire(ctx context.Context, id Identity, owner string, version int64) error

	// CreateReadDesire creates a ReadDesire.
	// Returns ErrOwnerConflict if any existing sibling has a different owner, or
	// ErrAlreadyExists if the ReadDesire exists.
	CreateReadDesire(ctx context.Context, d ReadDesire) (ReadDesire, error)

	// GetReadDesire retrieves a previously created ReadDesire.
	// Returns ErrNotFound if no ReadDesire exists for the identity,
	// including when it names a desire of another type.
	GetReadDesire(ctx context.Context, id Identity) (ReadDesire, error)

	// DeleteReadDesire removes a ReadDesire.
	// Requires exact Version match and owner.
	// Returns ErrNotFound if no ReadDesire exists for the identity,
	// including when it names a desire of another type.
	DeleteReadDesire(ctx context.Context, id Identity, owner string, version int64) error

	// ListApplyDesires returns all ApplyDesires for a given management cluster.
	ListApplyDesires(ctx context.Context, managementCluster string) ([]ApplyDesire, error)

	// ListDeleteDesires returns all DeleteDesires for a given management cluster.
	ListDeleteDesires(ctx context.Context, managementCluster string) ([]DeleteDesire, error)

	// ListReadDesires returns all ReadDesires for a given management cluster.
	ListReadDesires(ctx context.Context, managementCluster string) ([]ReadDesire, error)

	// DeleteByPrefix removes desires matching a PrefixSelector within a management cluster.
	DeleteByPrefix(ctx context.Context, managementCluster string, sel PrefixSelector) error
}

// StatusStore manages the status side of desires (status-only updates and reads).
// Updates do not check ownership; version rules are per method.
type StatusStore interface {
	// GetApplyDesire retrieves an ApplyDesire including its status.
	// Returns ErrNotFound if no ApplyDesire exists for the identity,
	// including when it names a desire of another type.
	GetApplyDesire(ctx context.Context, id Identity) (ApplyDesire, error)

	// UpdateApplyDesireStatus updates only Status (and the CAS Version), leaving
	// Spec and Generation unchanged.
	// Requires exact Version match; returns ErrVersionConflict if stale.
	// Returns ErrNotFound if no ApplyDesire exists for the identity,
	// including when it names a desire of another type.
	// Does not check ownership.
	UpdateApplyDesireStatus(ctx context.Context, id Identity, status Status, version int64) (ApplyDesire, error)

	// GetDeleteDesire retrieves a DeleteDesire including its status.
	// Returns ErrNotFound if no DeleteDesire exists for the identity,
	// including when it names a desire of another type.
	GetDeleteDesire(ctx context.Context, id Identity) (DeleteDesire, error)

	// UpdateDeleteDesireStatus updates only the Status field of a DeleteDesire.
	// Requires exact Version match; returns ErrVersionConflict if stale.
	// Returns ErrNotFound if no DeleteDesire exists for the identity,
	// including when it names a desire of another type.
	// Does not check ownership.
	UpdateDeleteDesireStatus(ctx context.Context, id Identity, status Status, version int64) (DeleteDesire, error)

	// GetReadDesire retrieves a ReadDesire including its status.
	// Returns ErrNotFound if no ReadDesire exists for the identity,
	// including when it names a desire of another type.
	GetReadDesire(ctx context.Context, id Identity) (ReadDesire, error)

	// UpdateReadDesireStatus updates ReadDesire status, optionally including
	// KubeContent. It does not check ownership or advance Version.
	// Returns ErrNotFound if no ReadDesire exists for the identity,
	// including when it names a desire of another type.
	UpdateReadDesireStatus(ctx context.Context, id Identity, status ReadStatus) (ReadDesire, error)
}

// SweeperStore lets the sweeper act on desires that another caller owns. Each
// method is the SpecStore method of the same name without the owner check. The
// store does not authorize callers. A backend returns it separately from its
// SpecStore, so a SpecStore holder cannot reach it by type assertion.
type SweeperStore interface {
	// CreateDeleteDesire also removes a sibling ApplyDesire, whatever
	// its owner. A sibling ReadDesire keeps its Owner.
	CreateDeleteDesire(ctx context.Context, d DeleteDesire) (DeleteDesire, error)

	// DeleteDeleteDesire requires an exact Version match.
	DeleteDeleteDesire(ctx context.Context, id Identity, version int64) error

	// DeleteReadDesire requires an exact Version match.
	DeleteReadDesire(ctx context.Context, id Identity, version int64) error
}
