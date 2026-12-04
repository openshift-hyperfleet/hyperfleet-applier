package client

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/openshift-hyperfleet/hyperfleet-applier/pkg/desire"
)

func TestCanceledRefreshPreservesLastCompleteView(t *testing.T) {
	var calls atomic.Int32
	started := make(chan struct{})
	c, _ := fixture(t, func(w http.ResponseWriter, r *http.Request) {
		switch calls.Add(1) {
		case 1:
			sendJSON(w, map[string]any{itemsField: []any{item(desire.TypeApply, "seed")}})
		case 2:
			close(started)
			<-r.Context().Done()
		default:
			sendJSON(w, map[string]any{itemsField: []any{item(desire.TypeApply, "recovered")}})
		}
	})
	_, err := c.ListReferences(t.Context(), desire.TypeApply)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, listErr := c.ListReferences(ctx, desire.TypeApply)
		done <- listErr
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("second refresh did not start")
	}
	waiter, stop := context.WithCancel(t.Context())
	stop()
	_, err = c.ListReferences(waiter, desire.TypeApply)
	require.ErrorIs(t, err, context.Canceled)
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	refs, ok := c.LastComplete(desire.TypeApply)
	require.True(t, ok)
	require.Equal(t, "seed", refs[0].Identity.Name)
	refs, err = c.ListReferences(t.Context(), desire.TypeApply)
	require.NoError(t, err)
	require.Equal(t, "recovered", refs[0].Identity.Name)
	require.EqualValues(t, 3, calls.Load())
}
