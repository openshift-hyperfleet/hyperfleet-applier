package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/getkin/kin-openapi/openapi3filter"
	"github.com/getkin/kin-openapi/routers/legacy"
	"github.com/openshift-hyperfleet/hyperfleet-desire-store-spec/schemas"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/openshift-hyperfleet/hyperfleet-applier/pkg/desire"
)

// Validate both sides against the released module used by make generate. The
// TLS fixture supplies auth, which is a separate assertion on each request.
func checked(t *testing.T, next http.HandlerFunc) http.HandlerFunc {
	t.Helper()
	data, err := schemas.FS.ReadFile("desire-store/openapi.yaml")
	require.NoError(t, err)
	doc, err := openapi3.NewLoader().LoadFromData(data)
	require.NoError(t, err)
	router, err := legacy.NewRouter(doc)
	require.NoError(t, err)
	return func(w http.ResponseWriter, r *http.Request) {
		route, params, routeErr := router.FindRoute(r)
		if routeErr != nil {
			t.Error(routeErr)
			w.WriteHeader(400)
			return
		}
		input := &openapi3filter.RequestValidationInput{Request: r, PathParams: params, Route: route,
			Options: &openapi3filter.Options{AuthenticationFunc: openapi3filter.NoopAuthenticationFunc}}
		if reqErr := openapi3filter.ValidateRequest(r.Context(), input); reqErr != nil {
			t.Error(reqErr)
			w.WriteHeader(400)
			return
		}
		if r.Header.Get("Authorization") != "Bearer first-token" {
			t.Error("missing projected credential")
		}
		result := httptest.NewRecorder()
		next(result, r)
		output := &openapi3filter.ResponseValidationInput{RequestValidationInput: input, Status: result.Code,
			Header: result.Header(), Options: &openapi3filter.Options{IncludeResponseStatus: true}}
		output.SetBodyBytes(result.Body.Bytes())
		if respErr := openapi3filter.ValidateResponse(r.Context(), output); respErr != nil {
			t.Error(respErr)
		}
		for key, values := range result.Header() {
			w.Header()[key] = slices.Clone(values)
		}
		w.WriteHeader(result.Code)
		_, _ = w.Write(result.Body.Bytes())
	}
}

func TestPublishedContract(t *testing.T) {
	const precise = "9007199254740993"
	for _, kind := range desire.AllTypes() {
		t.Run(string(kind), func(t *testing.T) {
			id := identity(kind, "test")
			c, _ := fixture(t, checked(t, func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.URL.Query().Has("type"):
					sendJSON(w, map[string]any{itemsField: []any{item(kind, id.Name)}})
				case r.Method == http.MethodGet:
					d := record(kind, id.Name)
					if kind == desire.TypeRead {
						d["status"] = json.RawMessage(`{"kubeContent":{"n":9007199254740993}}`)
					}
					if kind == desire.TypeApply {
						d["kubeContent"] = json.RawMessage(`{"apiVersion":"v1","kind":"ConfigMap",
						"metadata":{"name":"test","namespace":"ns","generation":9007199254740993}}`)
					}
					d["optional_future_field"] = "additive"
					sendJSON(w, d)
				default:
					if r.URL.Path != "/api/hyperfleet/desire-store/v1/partitions/"+partition+"/desires/"+identifier(id)+"/status" {
						t.Error("wrong status route", r.URL.Path)
					}
					var body map[string]json.RawMessage
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
						t.Error(err)
					}
					if kind == desire.TypeRead {
						if _, ok := body["version"]; ok || !bytes.Contains(body["status"], []byte(precise)) {
							t.Error("invalid read status")
						}
					} else if string(body["version"]) != "7" {
						t.Error("missing reconciliation version")
					}
					w.WriteHeader(http.StatusNoContent)
				}
			}))
			ctx := t.Context()
			refs, err := c.ListReferences(ctx, kind)
			require.NoError(t, err)
			require.Len(t, refs, 1)
			require.Equal(t, id, refs[0].Identity)
			switch kind {
			case desire.TypeApply:
				d, err := c.GetApplyDesire(ctx, id)
				require.NoError(t, err)
				require.Contains(t, string(d.Spec.KubeContent), precise)
				require.Equal(t, int64(1), d.Generation)
				require.NoError(t, c.WriteApplyStatus(ctx, id, d.Status, d.Version))
			case desire.TypeDelete:
				d, err := c.GetDeleteDesire(ctx, id)
				require.NoError(t, err)
				require.Equal(t, "clusters/123", d.OriginID)
				require.NoError(t, c.WriteDeleteStatus(ctx, id, d.Status, d.Version))
			case desire.TypeRead:
				d, err := c.GetReadDesire(ctx, id)
				require.NoError(t, err)
				require.Equal(t, "v1", d.TargetVersion)
				require.NoError(t, c.WriteReadStatus(ctx, id, d.Status))
			}
		})
	}
}

func TestUncertainStatusWrite(t *testing.T) {
	const (
		throttled        = "rate-limited"
		recreated        = "recreated"
		committed        = "committed"
		explicitConflict = "explicit-conflict"
		overwritten      = "read-overwritten"
		superseded       = "superseded"
		specUpdate       = "spec-update"
		unchanged        = "unchanged"
	)
	scenarios := []string{committed, unchanged, specUpdate, superseded, recreated,
		explicitConflict, overwritten, throttled}
	for _, scenario := range scenarios {
		t.Run(scenario, func(t *testing.T) {
			kind := desire.TypeApply
			version := int64(7)
			switch scenario {
			case overwritten:
				kind = desire.TypeRead
			case recreated:
				kind = desire.TypeDelete
				version = 1
			}
			id := identity(kind, "test")
			status := desire.Status{Conditions: []metav1.Condition{{Type: "Successful", ObservedGeneration: 1}}}
			if scenario == recreated {
				status.Conditions[0].Reason = desire.ReasonDeleted
				status.Conditions[0].Status = metav1.ConditionTrue
			}
			sent, err := json.Marshal(status)
			require.NoError(t, err)
			var requests []string
			c, _ := fixture(t, func(w http.ResponseWriter, r *http.Request) {
				requests = append(requests, r.Method)
				if r.Method == http.MethodPut {
					var body struct{ Version int64 }
					if decodeErr := json.NewDecoder(r.Body).Decode(&body); decodeErr != nil {
						t.Error(decodeErr)
					}
					if kind != desire.TypeRead && body.Version != version {
						t.Error("upgraded status version")
					}
					if len(requests) == 1 {
						if scenario == throttled {
							w.Header().Set("Retry-After", "1")
							w.WriteHeader(http.StatusTooManyRequests)
							return
						}
						if scenario == explicitConflict {
							w.WriteHeader(409)
							sendJSON(w, map[string]string{codeField: "HYPERFLEET-CNF-002"})
							return
						}
						if scenario == committed {
							// Simulate the handler committing and the connection closing before headers arrive.
							conn, _, hijackErr := http.NewResponseController(w).Hijack()
							if hijackErr != nil {
								t.Error(hijackErr)
								return
							}
							_ = conn.Close()
							return
						}
						w.WriteHeader(http.StatusBadGateway)
						return
					}
					w.WriteHeader(http.StatusNoContent)
					return
				}
				if scenario == superseded {
					w.WriteHeader(404)
					sendJSON(w, map[string]string{codeField: notFoundCode})
					return
				}
				d := record(kind, id.Name)
				if scenario == committed {
					d["version"] = 8
					d["status"] = json.RawMessage(sent)
				}
				if scenario == recreated {
					// Same path after delete-and-create. The replacement starts at version and generation one.
					d["version"] = 1
					d["owner"] = "system:serviceaccount:new-namespace:adapter"
				}
				if scenario == specUpdate {
					d["version"] = 8
					d["generation"] = 2
				}
				sendJSON(w, d)
			})
			var clock fakeTime
			clock.install(c)
			switch kind {
			case desire.TypeRead:
				err = c.WriteReadStatus(t.Context(), id, desire.ReadStatus{Status: status})
			case desire.TypeDelete:
				err = c.WriteDeleteStatus(t.Context(), id, status, version)
			case desire.TypeApply:
				err = c.WriteApplyStatus(t.Context(), id, status, version)
			}
			switch scenario {
			case committed:
				require.NoError(t, err)
				require.Equal(t, []string{http.MethodPut, http.MethodGet}, requests)
			case throttled:
				require.NoError(t, err)
				require.Equal(t, []string{http.MethodPut, http.MethodPut}, requests)
			case unchanged, specUpdate, recreated:
				require.ErrorIs(t, err, desire.ErrVersionConflict)
				require.Equal(t, []string{http.MethodPut, http.MethodGet}, requests)
			case superseded:
				require.ErrorIs(t, err, desire.ErrNotFound)
				var readback *HTTPError
				require.ErrorAs(t, err, &readback)
				require.Equal(t, http.StatusNotFound, readback.Status)
				require.ErrorContains(t, err, "desire store HTTP 502")
				require.ErrorContains(t, err, "desire store HTTP 404 "+notFoundCode)
				require.Equal(t, []string{http.MethodPut, http.MethodGet}, requests)
			case explicitConflict:
				require.ErrorIs(t, err, desire.ErrVersionConflict)
				require.Len(t, requests, 1)
			case overwritten:
				require.Error(t, err)
				require.Len(t, requests, 2)
			}
		})
	}
}

func TestCommittedReadStatusAfterNumberNormalization(t *testing.T) {
	id := identity(desire.TypeRead, "normalized")
	var requests []string
	stored := ""
	c, _ := fixture(t, func(w http.ResponseWriter, r *http.Request) {
		requests = append(requests, r.Method)
		if r.Method == http.MethodPut {
			var put struct{ Status desire.ReadStatus }
			if err := json.NewDecoder(r.Body).Decode(&put); err != nil {
				t.Error(err)
			}
			// Model JSONB's numeric representation after the service committed the write.
			stored = strings.ReplaceAll(string(put.Status.KubeContent), "1e3", "1000")
			w.WriteHeader(http.StatusGatewayTimeout)
			return
		}
		d := record(id.Type, id.Name)
		d["status"] = desire.ReadStatus{KubeContent: json.RawMessage(stored)}
		sendJSON(w, d)
	})
	var clock fakeTime
	clock.install(c)
	status := desire.ReadStatus{KubeContent: json.RawMessage(`{"a":[1e3,9007199254740993]}`)}
	require.NoError(t, c.WriteReadStatus(t.Context(), id, status))
	require.Equal(t, []string{http.MethodPut, http.MethodGet}, requests)
}

func TestStatusComparisonPreservesWholeObservation(t *testing.T) {
	a := json.RawMessage(`{"n":9007199254740993,"metadata":{"generation":4}}`)
	require.True(t, statusMatches(a, json.RawMessage(`{"metadata":{"generation":4}, "n":9007199254740993}`)))
	require.False(t, statusMatches(a, json.RawMessage(`{"metadata":{"generation":4}, "n":9007199254740992}`)))
	require.False(t, statusMatches(a, json.RawMessage(`{"metadata":{"generation":5}, "n":9007199254740993}`)))
}

func TestReturnedIdentityAndColonName(t *testing.T) {
	for _, valid := range []bool{false, true} {
		t.Run(fmt.Sprint(valid), func(t *testing.T) {
			id := identity(desire.TypeDelete, "system:controller:example")
			c, _ := fixture(t, func(w http.ResponseWriter, r *http.Request) {
				if !strings.HasSuffix(r.URL.Path, "/"+identifier(id)) {
					t.Error("wrong encoded identifier")
				}
				d := record(id.Type, id.Name)
				if !valid {
					d["name"] = "other"
				}
				sendJSON(w, d)
			})
			_, err := c.GetDeleteDesire(context.Background(), id)
			if valid {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}
