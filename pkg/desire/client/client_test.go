package client

import (
	"compress/gzip"
	"context"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/openshift-hyperfleet/hyperfleet-applier/pkg/desire"
)

const (
	itemsField     = "items"
	codeField      = "code"
	notFoundCode   = "HYPERFLEET-NTF-001"
	partition      = "cluster-a"
	otherPartition = "other"
	cursor         = "key+/=?&"
)

func bundle(t *testing.T, path string, certs ...*x509.Certificate) {
	t.Helper()
	var data []byte
	for _, cert := range certs {
		data = append(data, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw})...)
	}
	require.NoError(t, os.WriteFile(path, data, 0o600))
}

func fixture(t *testing.T, handler http.HandlerFunc) (*Client, Config) {
	t.Helper()
	s := httptest.NewTLSServer(handler)
	t.Cleanup(s.Close)
	dir := t.TempDir()
	cfg := Config{GatewayURL: s.URL, Partition: partition, TokenFile: filepath.Join(dir, "token"),
		CABundleFile: filepath.Join(dir, "ca.pem"), PageSize: 1}
	bundle(t, cfg.CABundleFile, s.Certificate())
	require.NoError(t, os.WriteFile(cfg.TokenFile, []byte("first-token"), 0o600))
	c, err := New(cfg)
	require.NoError(t, err)
	t.Cleanup(c.Close)
	return c, cfg
}

func identity(kind desire.DesireType, name string) desire.Identity {
	return desire.Identity{ManagementCluster: partition, Type: kind, Resource: "configmaps", Namespace: "ns", Name: name}
}

func item(kind desire.DesireType, name string) map[string]any {
	ref := map[string]any{"type": kind, "group": "", "resource": "configmaps",
		"namespace": "ns", "name": name, "version": 7}
	if kind == desire.TypeRead {
		ref["target_version"] = "v1"
	}
	return ref
}

func record(kind desire.DesireType, name string) map[string]any {
	d := item(kind, name)
	d["id"], d["owner"], d["resource_id"], d["generation"] = identifier(identity(kind, name)),
		"system:serviceaccount:hyperfleet:adapter", "clusters/123", 1
	if kind == desire.TypeApply {
		d["kubeContent"] = json.RawMessage(`{"apiVersion":"v1","kind":"ConfigMap",
			"metadata":{"name":"test","namespace":"ns"}}`)
	}
	return d
}

func sendJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(v); err != nil {
		panic(err)
	}
}

// fakeTime drives both the operation budget and the shared 429 cooldown.
type fakeTime struct {
	current time.Time
	waits   []time.Duration
	mu      sync.Mutex
}

func (f *fakeTime) now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.current
}

func (f *fakeTime) advance(d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.current = f.current.Add(d)
}

func (f *fakeTime) install(c *Client) {
	f.current = time.Unix(1764000000, 0)
	c.now = f.now
	c.jitter = func(ceiling time.Duration) time.Duration { return ceiling }
	c.sleep = func(ctx context.Context, d time.Duration) error {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.waits = append(f.waits, d)
		f.current = f.current.Add(d)
		return ctx.Err()
	}
}

func TestListPublishesOnlyCompleteViews(t *testing.T) {
	cases := []string{"first", "middle", "last", "missing-items", "wrong-type", "repeated-cursor",
		"null-cursor", "missing-group"}
	for _, bad := range cases {
		t.Run(bad, func(t *testing.T) {
			mode := "seed"
			var page int
			c, _ := fixture(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Query().Get("type") != "apply" || r.URL.Query().Get("limit") != "1" {
					t.Error("missing type or page size")
				}
				if mode == "seed" {
					sendJSON(w, map[string]any{itemsField: []any{item(desire.TypeApply, "seed")}})
					return
				}
				if mode == "empty" {
					sendJSON(w, map[string]any{itemsField: []any{}})
					return
				}
				page++
				if (bad == "first" && page == 1) || (bad == "middle" && page == 2) || (bad == "last" && page == 3) {
					w.WriteHeader(http.StatusForbidden)
					return
				}
				if page == 2 && r.URL.Query().Get("cursor") != cursor {
					t.Error("opaque cursor changed")
				}
				ref := item(desire.TypeApply, fmt.Sprintf("new-%d", page))
				data := map[string]any{itemsField: []any{ref}, "next_cursor": cursor}
				if page == 2 {
					switch bad {
					case "null-cursor":
						data["next_cursor"] = nil
					case "missing-items":
						delete(data, itemsField)
					case "wrong-type":
						data[itemsField] = []any{item(desire.TypeRead, "wrong")}
					case "missing-group":
						delete(ref, "group")
					case "repeated-cursor": // same cursor as the first page
					default:
						data["next_cursor"] = "final"
					}
				}
				sendJSON(w, data)
			})
			_, ok := c.LastComplete(desire.TypeApply)
			require.False(t, ok)
			initial, err := c.ListReferences(t.Context(), desire.TypeApply)
			require.NoError(t, err)
			initial[0].Identity.Name = "changed-by-caller"
			mode = "fail"
			_, err = c.ListReferences(t.Context(), desire.TypeApply)
			require.Error(t, err)
			stored, ok := c.LastComplete(desire.TypeApply)
			require.True(t, ok)
			require.Len(t, stored, 1)
			require.Equal(t, "seed", stored[0].Identity.Name)
			mode = "empty"
			_, err = c.ListReferences(t.Context(), desire.TypeApply)
			require.NoError(t, err)
			stored, ok = c.LastComplete(desire.TypeApply)
			require.True(t, ok)
			require.Empty(t, stored)
		})
	}
}

func TestDecompressedResponseLimitPreservesLastComplete(t *testing.T) {
	const limit = 256
	var calls atomic.Int32
	_, cfg := fixture(t, func(w http.ResponseWriter, r *http.Request) {
		switch calls.Add(1) {
		case 1:
			sendJSON(w, map[string]any{itemsField: []any{item(desire.TypeApply, "seed")}})
		case 2:
			sendJSON(w, map[string]any{itemsField: []any{}, "next_cursor": cursor})
		case 3, 4:
			body := `{"items":[]}`
			body += strings.Repeat(" ", limit-len(body))
			if r.URL.Query().Has("cursor") {
				body += " " // One byte over, despite a small compressed transfer.
			}
			w.Header().Set("Content-Encoding", "gzip")
			writer := gzip.NewWriter(w)
			_, err := writer.Write([]byte(body))
			if err != nil {
				t.Error(err)
			}
			if err := writer.Close(); err != nil {
				t.Error(err)
			}
		default:
			t.Error("unexpected extra request")
		}
	})
	for _, invalid := range []int64{-1, math.MaxInt64} {
		cfg.MaxResponseBytes = invalid
		_, err := New(cfg)
		require.Error(t, err)
	}
	cfg.MaxResponseBytes = limit
	c, err := New(cfg)
	require.NoError(t, err)
	t.Cleanup(c.Close)
	refs, err := c.ListReferences(t.Context(), desire.TypeApply)
	require.NoError(t, err)
	_, err = c.ListReferences(t.Context(), desire.TypeApply)
	require.ErrorContains(t, err, "exceeds 256 bytes")
	require.NotErrorIs(t, err, ErrUnreachable)
	stored, ok := c.LastComplete(desire.TypeApply)
	require.True(t, ok)
	require.Equal(t, refs, stored)
	require.EqualValues(t, 3, calls.Load())
	refs, err = c.ListReferences(t.Context(), desire.TypeApply)
	require.NoError(t, err)
	require.Empty(t, refs)
}

func TestHealthyPaginationCanOutlastRetryWindow(t *testing.T) {
	var clock fakeTime
	c, _ := fixture(t, func(w http.ResponseWriter, r *http.Request) {
		clock.advance(retryWindow)
		page := map[string]any{itemsField: []any{item(desire.TypeRead, "one")}}
		if r.URL.Query().Get("cursor") == "" {
			page["next_cursor"] = cursor
		} else {
			page[itemsField] = []any{item(desire.TypeRead, "two")}
		}
		sendJSON(w, page)
	})
	clock.install(c)
	refs, err := c.ListReferences(t.Context(), desire.TypeRead)
	require.NoError(t, err)
	require.Len(t, refs, 2)
	require.Equal(t, "v1", refs[1].TargetVersion)
}

func TestRetryClassification(t *testing.T) {
	for _, status := range []int{400, 401, 403, 404, 409, 422, 500, 502, 503, 504} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			count := 0
			c, _ := fixture(t, func(w http.ResponseWriter, _ *http.Request) {
				count++
				if count == 1 {
					w.WriteHeader(status)
					return
				}
				sendJSON(w, map[string]any{itemsField: []any{}})
			})
			var clock fakeTime
			clock.install(c)
			_, err := c.ListReferences(t.Context(), desire.TypeRead)
			if status == 502 || status == 503 || status == 504 {
				require.NoError(t, err)
				require.Equal(t, 2, count)
			} else {
				require.EqualError(t, err, fmt.Sprintf("desire store HTTP %d", status))
				require.Equal(t, 1, count)
			}
		})
	}
}

func TestConnectionErrorMasksAttemptCancellation(t *testing.T) {
	for _, cause := range []error{context.Canceled, context.DeadlineExceeded} {
		err := connectionError(fmt.Errorf("transport: %w", cause))
		require.ErrorIs(t, err, ErrUnreachable)
		require.NotErrorIs(t, err, cause)
		require.ErrorContains(t, err, cause.Error())
	}
}

func TestRetryExhaustionAndCancellation(t *testing.T) {
	c, _ := fixture(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) })
	var clock fakeTime
	clock.install(c)
	_, err := c.ListReferences(t.Context(), desire.TypeRead)
	require.ErrorIs(t, err, ErrRetryExhausted)
	require.NotErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second,
		16 * time.Second, backoffCap, backoffCap}, clock.waits)
	ctx, cancel := context.WithCancel(t.Context())
	c.sleep = func(context.Context, time.Duration) error { cancel(); return ctx.Err() }
	_, err = c.ListReferences(ctx, desire.TypeRead)
	require.ErrorIs(t, err, context.Canceled)
}

func TestPartitionCooldownAndTokenRotation(t *testing.T) {
	for _, form := range []string{"seconds", "date", "missing"} {
		t.Run(form, func(t *testing.T) {
			var clock fakeTime
			var cfg Config
			var attempts int
			c, config := fixture(t, func(w http.ResponseWriter, r *http.Request) {
				attempts++
				switch attempts {
				case 1:
					if r.Header.Get("Authorization") != "Bearer first-token" {
						t.Error("missing initial credential")
					}
					if err := os.WriteFile(cfg.TokenFile, []byte("second-token"), 0o600); err != nil {
						t.Error(err)
					}
					switch form {
					case "seconds":
						w.Header().Set("Retry-After", "35")
					case "date":
						w.Header().Set("Retry-After", clock.now().Add(35*time.Second).UTC().Format(http.TimeFormat))
					}
					w.WriteHeader(http.StatusTooManyRequests)
				default:
					if r.Header.Get("Authorization") != "Bearer second-token" || r.Header.Get("X-Wristband") != "" {
						t.Error("incorrect rotated credential")
					}
					sendJSON(w, map[string]any{itemsField: []any{}})
				}
			})
			cfg = config
			clock.install(c)
			_, err := c.ListReferences(t.Context(), desire.TypeRead)
			require.NoError(t, err)
			want := 35 * time.Second
			if form == "missing" {
				want = time.Second
			}
			require.Equal(t, []time.Duration{want}, clock.waits)
		})
	}
	requests := 0
	c, _ := fixture(t, func(w http.ResponseWriter, _ *http.Request) {
		requests++
		if requests == 1 {
			w.Header().Set("Retry-After", "180")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		sendJSON(w, map[string]any{itemsField: []any{}})
	})
	var clock fakeTime
	clock.install(c)
	for _, kind := range []desire.DesireType{desire.TypeApply, desire.TypeRead, desire.TypeDelete} {
		_, err := c.ListReferences(t.Context(), kind)
		require.ErrorIs(t, err, ErrRetryExhausted)
	}
	require.Equal(t, 1, requests)
	clock.advance(3 * time.Minute)
	_, err := c.ListReferences(t.Context(), desire.TypeRead)
	require.NoError(t, err)
}

func TestRecordAbsenceAndPartitionIsolation(t *testing.T) {
	var code string
	var requests int
	c, cfg := fixture(t, func(w http.ResponseWriter, _ *http.Request) {
		requests++
		w.WriteHeader(http.StatusNotFound)
		sendJSON(w, map[string]string{codeField: code})
	})
	id := identity(desire.TypeApply, "test")
	for _, value := range []string{"HYPERFLEET-NTF-000", "", "unknown", notFoundCode} {
		code = value
		_, err := c.GetApplyDesire(t.Context(), id)
		require.Error(t, err)
		require.Equal(t, value == notFoundCode, errors.Is(err, desire.ErrNotFound))
	}
	initial := requests
	id.ManagementCluster = otherPartition
	_, err := c.GetApplyDesire(t.Context(), id)
	require.Error(t, err)
	require.Equal(t, initial, requests)
	require.NoError(t, os.Remove(cfg.TokenFile))
	_, err = c.ListReferences(t.Context(), desire.TypeRead)
	require.Error(t, err)
	require.Equal(t, initial, requests)
}

func TestWrongTypeIdentityIsNotFoundWithoutRequest(t *testing.T) {
	var requests int
	c, _ := fixture(t, func(w http.ResponseWriter, _ *http.Request) {
		requests++
		w.WriteHeader(http.StatusNotFound)
		sendJSON(w, map[string]string{codeField: notFoundCode})
	})
	base := identity(desire.TypeApply, "typed-guard")
	calls := []struct {
		name string
		run  func(id desire.Identity) error
		want desire.DesireType
	}{
		{name: "GetApplyDesire", want: desire.TypeApply, run: func(id desire.Identity) error {
			_, err := c.GetApplyDesire(t.Context(), id)
			return err
		}},
		{name: "GetDeleteDesire", want: desire.TypeDelete, run: func(id desire.Identity) error {
			_, err := c.GetDeleteDesire(t.Context(), id)
			return err
		}},
		{name: "GetReadDesire", want: desire.TypeRead, run: func(id desire.Identity) error {
			_, err := c.GetReadDesire(t.Context(), id)
			return err
		}},
		{name: "WriteApplyStatus", want: desire.TypeApply, run: func(id desire.Identity) error {
			return c.WriteApplyStatus(t.Context(), id, desire.Status{}, 1)
		}},
		{name: "WriteDeleteStatus", want: desire.TypeDelete, run: func(id desire.Identity) error {
			return c.WriteDeleteStatus(t.Context(), id, desire.Status{}, 1)
		}},
		{name: "WriteReadStatus", want: desire.TypeRead, run: func(id desire.Identity) error {
			return c.WriteReadStatus(t.Context(), id, desire.ReadStatus{})
		}},
	}
	for _, call := range calls {
		for _, kind := range desire.AllTypes() {
			if kind == call.want {
				continue
			}
			t.Run(call.name+" with "+string(kind)+" identity", func(t *testing.T) {
				id := base
				id.Type = kind
				require.ErrorIs(t, call.run(id), desire.ErrNotFound)
			})
		}
	}
	require.Zero(t, requests, "a wrong-type identity must not reach the gateway")
}

func TestPathGuardKeepsOtherIdentityErrors(t *testing.T) {
	var requests int
	c, _ := fixture(t, func(w http.ResponseWriter, _ *http.Request) {
		requests++
		w.WriteHeader(http.StatusNotFound)
		sendJSON(w, map[string]string{codeField: notFoundCode})
	})
	valid := identity(desire.TypeApply, "typed-guard")
	// want is the guard error each case keeps; nil means the case keeps
	// Identity.Validate's detailed error instead.
	cases := []struct {
		name string
		want error
		id   desire.Identity
	}{
		{"wrong partition", errNotAddressable, func() desire.Identity {
			id := valid
			id.ManagementCluster = otherPartition
			return id
		}()},
		{"missing name", errNotAddressable, func() desire.Identity { id := valid; id.Name = ""; return id }()},
		{"wrong partition with mismatched type", errNotAddressable, func() desire.Identity {
			id := valid
			id.ManagementCluster = otherPartition
			id.Type = desire.TypeRead
			return id
		}()},
		{"missing name with mismatched type", errNotAddressable, func() desire.Identity {
			id := valid
			id.Name = ""
			id.Type = desire.TypeRead
			return id
		}()},
		{"malformed matching identity", nil, func() desire.Identity { id := valid; id.Resource = "-bad-"; return id }()},
		{"empty type", errNotAddressable, func() desire.Identity { id := valid; id.Type = ""; return id }()},
		{"unknown type", errNotAddressable, func() desire.Identity { id := valid; id.Type = "bogus"; return id }()},
		{"malformed other-type identity", errNotAddressable, func() desire.Identity {
			id := valid
			id.Type = desire.TypeDelete
			id.Resource = "-bad-"
			return id
		}()},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := c.GetApplyDesire(t.Context(), tc.id)
			require.Error(t, err)
			require.NotErrorIs(t, err, desire.ErrNotFound)
			if tc.want != nil {
				require.ErrorIs(t, err, tc.want)
				return
			}
			// A matching-type identity keeps the validation error itself.
			require.NotErrorIs(t, err, errNotAddressable)
			require.ErrorContains(t, err, "resource")
		})
	}
	require.Zero(t, requests, "a rejected identity must not reach the gateway")
}
