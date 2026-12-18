package client

import (
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"slices"
	"sync"
	"testing"

	"github.com/openshift-hyperfleet/hyperfleet-desire-store-spec/conformance"
	"github.com/stretchr/testify/require"

	"github.com/openshift-hyperfleet/hyperfleet-applier/pkg/desire"
)

func TestListReferencesSharedCursorCases(t *testing.T) {
	const kind = desire.TypeApply
	const collection = "/api/hyperfleet/desire-store/v1/partitions/" + partition + "/desires"
	for _, tc := range conformance.ListCases() {
		t.Run(tc.Name, func(t *testing.T) {
			require.Len(t, tc.Pages, len(tc.WantCursors)+1)
			type request struct {
				method, path, rawQuery string
			}
			var mu sync.Mutex
			var got []request
			pages := tc.Pages
			if tc.WantError {
				seed, err := json.Marshal(map[string]any{itemsField: []any{item(kind, "previous-scan")}})
				require.NoError(t, err)
				pages = []string{string(seed)}
			}
			// Do not use checked: the invalid second page must reach the client unchanged.
			c, _ := fixture(t, func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				i := len(got)
				got = append(got, request{method: r.Method, path: r.URL.Path, rawQuery: r.URL.RawQuery})
				if i >= len(pages) {
					http.Error(w, "unexpected extra list request", http.StatusBadRequest)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				if _, err := io.WriteString(w, pages[i]); err != nil {
					t.Errorf("write list page %d: %v", i+1, err)
				}
			})
			verifyRequests := func(wantCursors []string) {
				t.Helper()
				mu.Lock()
				defer mu.Unlock()
				require.Len(t, got, len(wantCursors)+1, "number of scripted list requests")
				for i, req := range got {
					require.Equal(t, http.MethodGet, req.method, "page %d", i+1)
					require.Equal(t, collection, req.path, "page %d", i+1)
					query, err := url.ParseQuery(req.rawQuery)
					require.NoError(t, err)
					want := url.Values{"type": {string(kind)}, "limit": {"1"}}
					if i > 0 {
						want.Set("cursor", wantCursors[i-1])
					}
					require.Equal(t, want, query, "page %d", i+1)
				}
			}

			var previous []Reference
			if tc.WantError {
				initial, err := c.ListReferences(t.Context(), kind)
				require.NoError(t, err)
				require.Equal(t, []Reference{{Identity: identity(kind, "previous-scan"), Version: 7}}, initial)
				verifyRequests(nil)
				stored, ok := c.LastComplete(kind)
				require.True(t, ok)
				require.Equal(t, initial, stored)
				previous = slices.Clone(stored)
				mu.Lock()
				pages, got = tc.Pages, nil
				mu.Unlock()
			}

			refs, err := c.ListReferences(t.Context(), kind)
			verifyRequests(tc.WantCursors)
			if tc.WantError {
				require.Empty(t, refs, "failed scan must not return its accumulated references")
				stored, ok := c.LastComplete(kind)
				require.True(t, ok)
				require.Equal(t, previous, stored, "failed scan must not replace the last complete view")
				require.ErrorContains(t, err, "empty next_cursor")
				return
			}
			require.NoError(t, err)
			ids := make([]string, 0, len(refs))
			for _, ref := range refs {
				require.Equal(t, partition, ref.Identity.ManagementCluster)
				ids = append(ids, identifier(ref.Identity))
			}
			require.Equal(t, tc.WantReferences, ids)
		})
	}
}
