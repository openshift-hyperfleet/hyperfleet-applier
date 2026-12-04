package main

import (
	"context"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	redisclient "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/openshift-hyperfleet/hyperfleet-applier/internal/reconciler"
	"github.com/openshift-hyperfleet/hyperfleet-applier/pkg/desire"
	"github.com/openshift-hyperfleet/hyperfleet-applier/pkg/desire/client"
)

const gateTestTimeout = 5 * time.Second

func newPartitionClient(t *testing.T, handler http.HandlerFunc) *client.Client {
	t.Helper()
	server := httptest.NewTLSServer(handler)
	t.Cleanup(server.Close)
	dir := t.TempDir()
	cfg := client.Config{Partition: "one", GatewayURL: server.URL, TokenFile: filepath.Join(dir, "token"),
		CABundleFile: filepath.Join(dir, "ca.pem")}
	require.NoError(t, os.WriteFile(cfg.TokenFile, []byte("projected"), 0o600))
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	require.NoError(t, os.WriteFile(cfg.CABundleFile, ca, 0o600))
	c, err := client.New(cfg)
	require.NoError(t, err)
	t.Cleanup(c.Close)
	return c
}

func TestLeaderWaitsForCompleteHTTPPartition(t *testing.T) {
	for _, held := range desire.AllTypes() {
		t.Run(string(held)+"/recover", func(t *testing.T) { testHeldPartitionPage(t, held, false) })
		t.Run(string(held)+"/lose-leadership", func(t *testing.T) { testHeldPartitionPage(t, held, true) })
	}
}

func testHeldPartitionPage(t *testing.T, held desire.DesireType, loseLeadership bool) {
	t.Helper()
	reached := make(chan struct{})
	release := make(chan struct{}, 1)
	defer close(release)
	var final atomic.Int32
	c := newPartitionClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("type") == string(held) {
			if !r.URL.Query().Has("cursor") {
				_, _ = w.Write([]byte(`{"items":[],"next_cursor":"last"}`))
				return
			}
			if final.Add(1) == 1 {
				close(reached)
				select {
				case <-release:
					w.WriteHeader(http.StatusServiceUnavailable)
				case <-r.Context().Done():
				}
				return
			}
		}
		_, _ = w.Write([]byte(`{"items":[]}`))
	})

	ctx, cancel := context.WithTimeout(t.Context(), gateTestTimeout)
	defer cancel()
	started := make(chan struct{}, 2)
	run := funcRunnable(func(ctx context.Context) error {
		for _, kind := range desire.AllTypes() {
			if _, complete := c.LastComplete(kind); !complete {
				t.Errorf("controller started before %s completed", kind)
			}
		}
		started <- struct{}{}
		<-ctx.Done()
		return nil
	})
	gate := partitionControllers{syncPartition: c.SyncPartition, interval: time.Millisecond,
		runnables: []reconciler.Runnable{run, run}}
	done := make(chan error, 1)
	go func() { done <- gate.Start(ctx) }()
	select {
	case <-reached:
	case <-started:
		t.Fatal("controller started before the held final page was requested")
	case <-ctx.Done():
		t.Fatal("did not reach the held final page")
	}
	require.Empty(t, started)
	if !loseLeadership {
		release <- struct{}{}
		for range 2 {
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal("controller did not start after the partition recovered")
			}
		}
	}
	cancel()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(gateTestTimeout):
		t.Fatal("controllers did not stop after leadership cancellation")
	}
	require.Empty(t, started, "controller started after leadership was lost")
}

func TestInitialPartitionReadRecovery(t *testing.T) {
	// Capture real Redis server errors, including their go-redis types.
	server := miniredis.RunT(t)
	rdb := redisclient.NewClient(&redisclient.Options{Addr: server.Addr(), MaxRetries: -1})
	t.Cleanup(func() { require.NoError(t, rdb.Close()) })
	require.NoError(t, rdb.Ping(t.Context()).Err())
	response := func(message string) error {
		server.SetError(message)
		err := rdb.Ping(t.Context()).Err()
		require.Error(t, err)
		return err
	}
	for _, tc := range []struct {
		cause error
		name  string
		retry bool
	}{
		{io.EOF, "EOF", true},
		{syscall.ECONNREFUSED, "connection refused", true},
		{response("LOADING dataset"), "loading", true},
		{response("TRYAGAIN later"), "try again", true},
		{client.ErrRetryExhausted, "retry allowance", true},
		{response("NOAUTH invalid credentials"), "credentials", false},
		{errors.New("invalid record"), "invalid record", false},
		{client.ErrCertificate, "certificate", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), gateTestTimeout)
			defer cancel()
			var attempts, starts int
			run := funcRunnable(func(context.Context) error {
				if attempts != 2 {
					t.Errorf("controller started after %d initial reads", attempts)
				}
				starts++
				cancel()
				return nil
			})
			gate := partitionControllers{interval: time.Millisecond, runnables: []reconciler.Runnable{run},
				syncPartition: func(context.Context) error {
					attempts++
					if attempts == 1 {
						return fmt.Errorf("initial read: %w", tc.cause)
					}
					return nil
				}}
			err := gate.Start(ctx)
			if tc.retry {
				require.NoError(t, err)
				require.Equal(t, 2, attempts)
				require.Equal(t, 1, starts)
			} else {
				require.ErrorIs(t, err, tc.cause)
				require.Equal(t, 1, attempts)
				require.Zero(t, starts)
			}
		})
	}
}
