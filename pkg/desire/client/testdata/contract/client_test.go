package contract_test

import (
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/openshift-hyperfleet/hyperfleet-applier/pkg/desire"
	"github.com/openshift-hyperfleet/hyperfleet-applier/pkg/desire/client"
	"github.com/openshift-hyperfleet/hyperfleet-applier/pkg/desire/client/internal/wire"
)

// Hide the local generator output to build from the sources a Go module consumer receives.
func TestClientBuildsWithoutGeneratedModels(t *testing.T) {
	generated, err := filepath.Abs("../../internal/wire/wire.gen.go")
	require.NoError(t, err)
	contents, err := json.Marshal(map[string]map[string]string{"Replace": {generated: ""}})
	require.NoError(t, err)
	overlay := filepath.Join(t.TempDir(), "overlay.json")
	require.NoError(t, os.WriteFile(overlay, contents, 0o600))

	cmd := exec.CommandContext(t.Context(), "go", "build", "-mod=readonly", "-overlay="+overlay, "../..")
	output, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", output)
}

// Exercise the public client with a peer using the generated v1 types.
func TestGeneratedPeer(t *testing.T) {
	const collection = "/api/hyperfleet/desire-store/v1/partitions/cluster-a/desires"
	const key = "apply::namespaces::test"
	const missing = "apply::namespaces::missing"
	core := ""
	ref := wire.DesireReference{Type: wire.Apply, Group: &core, Namespace: &core,
		Resource: "namespaces", Name: "test", Version: 7}
	manifest := json.RawMessage(`{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"test"}}`)
	updates := make(chan wire.StatusWrite, 1)
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+collection, func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(wire.DesireList{Items: []wire.DesireReference{ref}})
	})
	mux.HandleFunc("GET "+collection+"/"+key, func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(wire.Desire{Id: key, Type: ref.Type, Group: ref.Group, Namespace: ref.Namespace,
			Resource: ref.Resource, Name: ref.Name, Version: ref.Version, Generation: 3,
			Owner: "adapter", ResourceId: "clusters/123", KubeContent: manifest})
	})
	mux.HandleFunc("PUT "+collection+"/"+key+"/status", func(w http.ResponseWriter, r *http.Request) {
		var update wire.StatusWrite
		if err := json.NewDecoder(r.Body).Decode(&update); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		select {
		case updates <- update:
		default:
			t.Error("received more than one status write")
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET "+collection+"/"+missing, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		_ = json.NewEncoder(w).Encode(wire.ProblemDetails{Code: "HYPERFLEET-NTF-001", Status: http.StatusNotFound})
	})
	server := httptest.NewTLSServer(mux)
	t.Cleanup(server.Close)
	dir := t.TempDir()
	cfg := client.Config{GatewayURL: server.URL, Partition: "cluster-a", TokenFile: filepath.Join(dir, "token"),
		CABundleFile: filepath.Join(dir, "ca.pem")}
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	require.NoError(t, os.WriteFile(cfg.CABundleFile, ca, 0o600))
	require.NoError(t, os.WriteFile(cfg.TokenFile, []byte("projected"), 0o600))
	c, err := client.New(cfg)
	require.NoError(t, err)
	t.Cleanup(c.Close)

	refs, err := c.ListReferences(t.Context(), desire.TypeApply)
	require.NoError(t, err)
	require.Len(t, refs, 1)
	id := refs[0].Identity
	record, err := c.GetApplyDesire(t.Context(), id)
	require.NoError(t, err)
	require.Equal(t, int64(3), record.Generation)
	require.Equal(t, "clusters/123", record.OriginID)
	require.JSONEq(t, string(manifest), string(record.Spec.KubeContent))
	require.NoError(t, c.WriteApplyStatus(t.Context(), id, record.Status, record.Version))
	require.Len(t, updates, 1)
	update := <-updates
	require.Equal(t, ref.Version, update.Version)
	require.JSONEq(t, "{}", string(update.Status))

	id.Name = "missing"
	_, err = c.GetApplyDesire(t.Context(), id)
	require.ErrorIs(t, err, desire.ErrNotFound)
}
