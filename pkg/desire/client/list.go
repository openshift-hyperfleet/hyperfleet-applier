package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"sync"

	"github.com/openshift-hyperfleet/hyperfleet-applier/pkg/desire"
)

// Reference is the complete list item. Only a GET can supply content, generation and status.
type Reference struct {
	Identity      desire.Identity
	TargetVersion string
	Version       int64
}

// referenceFields are shared by list items and full records. Pointers distinguish
// a missing group or namespace from the valid empty string for a core or cluster-scoped resource.
type referenceFields struct {
	Group         *string           `json:"group"`
	Namespace     *string           `json:"namespace"`
	Type          desire.DesireType `json:"type"`
	Resource      string            `json:"resource"`
	Name          string            `json:"name"`
	TargetVersion string            `json:"target_version"`
	Version       int64             `json:"version"`
}

type view struct {
	refresh chan struct{}
	refs    []Reference
	mu      sync.RWMutex
	synced  bool
}

// LastComplete returns an isolated copy. ok distinguishes a successful empty list from cold start.
func (c *Client) LastComplete(kind desire.DesireType) (refs []Reference, ok bool) {
	v := c.views[kind]
	if v == nil {
		return nil, false
	}
	v.mu.RLock()
	defer v.mu.RUnlock()
	return slices.Clone(v.refs), v.synced
}

// SyncPartition obtains complete views of all three types before the first reconcile.
// Later mutating passes must still list fresh (ADR-0028).
func (c *Client) SyncPartition(ctx context.Context) error {
	for _, kind := range desire.AllTypes() {
		if _, err := c.ListReferences(ctx, kind); err != nil {
			return err
		}
	}
	return nil
}

// ListReferences publishes a new view only after all pages have succeeded.
func (c *Client) ListReferences(ctx context.Context, kind desire.DesireType) ([]Reference, error) {
	v := c.views[kind]
	if v == nil {
		return nil, fmt.Errorf("unknown desire type %q", kind)
	}
	select {
	case v.refresh <- struct{}{}:
		defer func() { <-v.refresh }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	op := c.operation()
	query := url.Values{"type": {string(kind)}, "limit": {strconv.Itoa(c.pageSize)}}
	seen := make(map[string]bool)
	refs := []Reference{}
	for {
		data, err := op.get(ctx, c.collection+"?"+query.Encode())
		if err != nil {
			return nil, err
		}
		var page struct {
			Items      []referenceFields `json:"items"`
			NextCursor json.RawMessage   `json:"next_cursor"`
		}
		if err := json.Unmarshal(data, &page); err != nil {
			return nil, fmt.Errorf("decode desire list: %w", err)
		}
		if page.Items == nil {
			return nil, errors.New("desire list has no items array")
		}
		for _, item := range page.Items {
			ref, err := c.reference(kind, item)
			if err != nil {
				return nil, err
			}
			refs = append(refs, ref)
		}
		if page.NextCursor == nil {
			break
		}
		var cursor *string
		if err := json.Unmarshal(page.NextCursor, &cursor); err != nil || cursor == nil || seen[*cursor] {
			return nil, errors.New("desire list returned an invalid or repeated cursor")
		}
		if *cursor == "" {
			return nil, errors.New("desire list returned an empty next_cursor")
		}
		seen[*cursor] = true
		query.Set("cursor", *cursor)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	v.mu.Lock()
	v.refs, v.synced = slices.Clone(refs), true
	v.mu.Unlock()
	return refs, nil
}

func (c *Client) reference(kind desire.DesireType, item referenceFields) (Reference, error) {
	if item.Group == nil || item.Namespace == nil || item.Type != kind ||
		item.Version < 1 || (kind == desire.TypeRead) != (item.TargetVersion != "") {
		return Reference{}, errors.New("invalid fields in desire reference")
	}
	id := desire.Identity{ManagementCluster: c.partition, Type: kind, Group: *item.Group,
		Resource: item.Resource, Namespace: *item.Namespace, Name: item.Name}
	if id.Name == "" {
		return Reference{}, errors.New("desire reference has an empty name")
	}
	if err := id.Validate(); err != nil {
		return Reference{}, err
	}
	return Reference{Identity: id, TargetVersion: item.TargetVersion, Version: item.Version}, nil
}
