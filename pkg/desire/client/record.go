package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net/http"

	"k8s.io/apimachinery/pkg/conversion"

	"github.com/openshift-hyperfleet/hyperfleet-applier/pkg/desire"
)

type recordResponse struct {
	referenceFields
	ID          string          `json:"id"`
	Owner       string          `json:"owner"`
	ResourceID  string          `json:"resource_id"`
	KubeContent json.RawMessage `json:"kubeContent"`
	Status      json.RawMessage `json:"status"`
	Generation  int64           `json:"generation"`
}

func object(data json.RawMessage) bool {
	trimmed := bytes.TrimSpace(data)
	return len(trimmed) > 0 && trimmed[0] == '{'
}

func (o *operation) record(ctx context.Context, path string, id desire.Identity) (recordResponse, error) {
	data, err := o.get(ctx, path)
	if err != nil {
		return recordResponse{}, err
	}
	var d recordResponse
	if err := json.Unmarshal(data, &d); err != nil {
		return recordResponse{}, fmt.Errorf("decode desire: %w", err)
	}
	if d.ID != identifier(id) || d.Type != id.Type || d.Group == nil || *d.Group != id.Group ||
		d.Namespace == nil || *d.Namespace != id.Namespace || d.Resource != id.Resource || d.Name != id.Name {
		return recordResponse{}, errors.New("desire GET returned a different or incomplete identity")
	}
	if d.Version < 1 || d.Generation < 1 || d.Owner == "" || d.ResourceID == "" ||
		(id.Type == desire.TypeRead) != (d.TargetVersion != "") ||
		(id.Type == desire.TypeApply) != (d.KubeContent != nil) ||
		(d.KubeContent != nil && !object(d.KubeContent)) || (d.Status != nil && !object(d.Status)) {
		return recordResponse{}, errors.New("invalid desire GET record")
	}
	return d, nil
}

func (c *Client) get(
	ctx context.Context, id desire.Identity, kind desire.DesireType, status any,
) (recordResponse, error) {
	path, err := c.path(id, kind)
	if err != nil {
		return recordResponse{}, err
	}
	d, err := c.operation().record(ctx, path, id)
	if err == nil && d.Status != nil {
		err = json.Unmarshal(d.Status, status)
	}
	return d, err
}

func (c *Client) GetApplyDesire(ctx context.Context, id desire.Identity) (desire.ApplyDesire, error) {
	var status desire.Status
	d, err := c.get(ctx, id, desire.TypeApply, &status)
	if err != nil {
		return desire.ApplyDesire{}, err
	}
	return desire.ApplyDesire{Identity: id, Owner: d.Owner, OriginID: d.ResourceID, Generation: d.Generation,
		Version: d.Version, Status: status, Spec: desire.ApplySpec{KubeContent: d.KubeContent}}, nil
}

func (c *Client) GetDeleteDesire(ctx context.Context, id desire.Identity) (desire.DeleteDesire, error) {
	var status desire.Status
	d, err := c.get(ctx, id, desire.TypeDelete, &status)
	if err != nil {
		return desire.DeleteDesire{}, err
	}
	return desire.DeleteDesire{Identity: id, Owner: d.Owner, OriginID: d.ResourceID, Generation: d.Generation,
		Version: d.Version, Status: status}, nil
}

func (c *Client) GetReadDesire(ctx context.Context, id desire.Identity) (desire.ReadDesire, error) {
	var status desire.ReadStatus
	d, err := c.get(ctx, id, desire.TypeRead, &status)
	if err != nil {
		return desire.ReadDesire{}, err
	}
	return desire.ReadDesire{Identity: id, Owner: d.Owner, OriginID: d.ResourceID, Generation: d.Generation,
		Version: d.Version, Status: status, TargetVersion: d.TargetVersion}, nil
}

func (c *Client) WriteApplyStatus(ctx context.Context, id desire.Identity, status desire.Status, version int64) error {
	return c.write(ctx, id, desire.TypeApply, status, version)
}

func (c *Client) WriteDeleteStatus(ctx context.Context, id desire.Identity, status desire.Status, version int64) error {
	return c.write(ctx, id, desire.TypeDelete, status, version)
}

func (c *Client) WriteReadStatus(ctx context.Context, id desire.Identity, status desire.ReadStatus) error {
	return c.write(ctx, id, desire.TypeRead, status, 0)
}

// PostgreSQL jsonb may expand exponent notation when it returns a stored status.
var statusEquality = conversion.EqualitiesOrDie(func(a, b json.Number) bool {
	if a == b {
		return true
	}
	x, xOK := new(big.Rat).SetString(a.String())
	y, yOK := new(big.Rat).SetString(b.String())
	return xOK && yOK && x.Cmp(y) == 0
})

// Compare everything submitted, including Kubernetes metadata and observedGeneration.
// Decode numbers without passing through float64.
func statusMatches(a, b json.RawMessage) bool {
	var left, right any
	decode := func(data json.RawMessage, dst *any) error {
		d := json.NewDecoder(bytes.NewReader(data))
		d.UseNumber()
		return d.Decode(dst)
	}
	return decode(a, &left) == nil && decode(b, &right) == nil &&
		statusEquality.DeepEqualWithNilDifferentFromEmpty(left, right)
}

func (c *Client) write(
	ctx context.Context, id desire.Identity, kind desire.DesireType, status any, version int64,
) error {
	path, err := c.path(id, kind)
	if err != nil {
		return err
	}
	if kind != desire.TypeRead && version < 1 {
		return errors.New("version must be positive on an Apply or Delete status write")
	}
	content, err := json.Marshal(status)
	if err != nil {
		return err
	}
	body, err := json.Marshal(struct {
		Status  json.RawMessage `json:"status"`
		Version int64           `json:"version,omitempty"`
	}{Status: content, Version: version})
	if err != nil {
		return err
	}
	op := c.operation()
	for {
		_, putErr := op.attempt(ctx, http.MethodPut, path+"/status", body)
		if putErr == nil {
			return nil
		}
		if err := op.backoff(ctx, putErr); err != nil {
			return err
		}
		var response *HTTPError
		if errors.As(putErr, &response) && response.Status == http.StatusTooManyRequests {
			continue // A rate-limited request was rejected before it committed.
		}
		d, err := op.record(ctx, path, id)
		if err != nil {
			return fmt.Errorf("read back status after uncertain PUT (%v): %w", putErr, err)
		}
		if statusMatches(d.Status, content) {
			return nil
		}
		if kind == desire.TypeRead {
			// A newer observation may already exist. Ask the worker to compute
			// a fresh observation rather than replaying an unversioned write.
			return errors.New("uncertain Read status write requires a fresh observation")
		}
		// A replacement can have the same numerical version. Reconcile its current
		// state before issuing another conditional status write.
		return desire.ErrVersionConflict
	}
}
