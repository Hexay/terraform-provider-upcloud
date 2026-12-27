package service_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/terraform-plugin-framework/providerserver"
	"github.com/hashicorp/terraform-plugin-go/tfprotov6"
	"github.com/hashicorp/terraform-plugin-go/tftypes"
	"github.com/stretchr/testify/require"

	"github.com/UpCloudLtd/terraform-provider-upcloud/upcloud"
)

const (
	createdID = "0d000001-0000-4000-8000-000000000001"
	parentID  = "0d000002-0000-4000-8000-000000000002"
	networkID = "03000003-0000-4000-8000-000000000003"
)

// TestFailedWaitAfterCreate checks that a resource stays in the state when waiting for it after a successful create request fails, and when deleting it is refused.
func TestFailedWaitAfterCreate(t *testing.T) {
	tests := []struct {
		typeName string
		config   string
		created  string
		id       string
	}{
		{
			typeName: "upcloud_kubernetes_cluster",
			config:   `{"name": "test", "network": "` + networkID + `", "zone": "de-fra1", "control_plane_ip_filter": [], "fetch_kubeconfig": true}`,
			created:  `{"uuid": "` + createdID + `", "name": "test", "network": "` + networkID + `", "network_cidr": "10.0.0.0/24", "zone": "de-fra1", "plan": "dev-md", "state": "pending", "version": "1.36"}`,
			id:       createdID,
		},
		{
			typeName: "upcloud_kubernetes_node_group",
			config:   `{"cluster": "` + parentID + `", "name": "test", "node_count": 2, "plan": "custom", "custom_plan": [{"cores": 1, "memory": 2048, "storage_size": 25}], "gpu_plan": [], "cloud_native_plan": [], "node_updates": [], "kubelet_args": [], "taint": []}`,
			created:  `{"name": "test", "count": 2, "plan": "custom", "custom_plan": {"cores": 1, "memory": 2048, "storage_size": 25, "storage_tier": "maxiops"}, "state": "pending"}`,
			id:       parentID + "/test",
		},
		{
			typeName: "upcloud_loadbalancer",
			config:   `{"name": "test", "plan": "development", "zone": "de-fra1", "networks": [{"name": "lan", "type": "private", "family": "IPv4", "network": "` + networkID + `"}]}`,
			created:  `{"uuid": "` + createdID + `", "name": "test", "plan": "development", "zone": "de-fra1", "configured_status": "started", "operational_state": "pending", "networks": [{"name": "lan", "type": "private", "family": "IPv4", "uuid": "` + networkID + `", "dns_name": "lb.example.com"}]}`,
			id:       createdID,
		},
		{
			typeName: "upcloud_gateway",
			config:   `{"name": "test", "zone": "de-fra1", "features": ["nat"], "router": [{"id": "` + parentID + `"}], "address": [{"name": "test"}]}`,
			created:  `{"uuid": "` + createdID + `", "name": "test", "zone": "de-fra1", "plan": "development", "features": ["nat"], "configured_status": "started", "operational_state": "pending", "routers": [{"uuid": "` + parentID + `"}], "addresses": []}`,
			id:       createdID,
		},
		{
			typeName: "upcloud_managed_object_storage",
			config:   `{"name": "test", "region": "europe-1", "configured_status": "started", "network": []}`,
			created:  `{"uuid": "` + createdID + `", "name": "test", "region": "europe-1", "configured_status": "started", "operational_state": "pending"}`,
			id:       createdID,
		},
		{
			typeName: "upcloud_file_storage",
			config:   `{"name": "test", "size": 250, "zone": "de-fra1", "configured_status": "stopped", "network": [{"uuid": "` + networkID + `", "name": "lan", "family": "IPv4"}]}`,
			created:  `{"uuid": "` + createdID + `", "name": "test", "size_gib": 250, "zone": "de-fra1", "configured_status": "stopped", "operational_state": "pending", "networks": []}`,
			id:       createdID,
		},
		{
			typeName: "upcloud_storage_backup",
			config:   `{"source_storage": "` + parentID + `", "title": "test"}`,
			created:  `{"storage": {"uuid": "` + createdID + `", "title": "test", "size": 10, "state": "online", "tier": "maxiops", "type": "backup", "zone": "de-fra1", "created": "2026-01-01T00:00:00Z"}}`,
			id:       createdID,
		},
	}

	for _, tt := range tests {
		t.Run(tt.typeName, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()

			refuseStatusChecks := &atomic.Bool{}
			refuseStatusChecks.Store(true)
			srv := newFakeAPI(t, tt.created, refuseStatusChecks)
			t.Setenv("UPCLOUD_DEBUG_API_BASE_URL", srv.URL)
			provider, typ := newProvider(ctx, t, tt.typeName)

			prior := dynamicValue(t, typ, tftypes.NewValue(typ, nil))
			config := &tfprotov6.DynamicValue{JSON: []byte(tt.config)}
			plan, err := provider.PlanResourceChange(ctx, &tfprotov6.PlanResourceChangeRequest{
				TypeName: tt.typeName, PriorState: prior, ProposedNewState: config, Config: config,
			})
			require.NoError(t, err)
			requireNoDiagnostics(t, plan.Diagnostics)

			created, err := provider.ApplyResourceChange(ctx, &tfprotov6.ApplyResourceChangeRequest{
				TypeName: tt.typeName, PriorState: prior, PlannedState: plan.PlannedState, Config: config, PlannedPrivate: plan.PlannedPrivate,
			})
			require.NoError(t, err)
			require.NotEmpty(t, created.Diagnostics)
			require.Contains(t, created.Diagnostics[0].Detail, "403")
			requireKnownWithID(t, typ, created.NewState, tt.id)

			refuseStatusChecks.Store(false)
			read, err := provider.ReadResource(ctx, &tfprotov6.ReadResourceRequest{TypeName: tt.typeName, CurrentState: created.NewState})
			require.NoError(t, err)
			requireNoDiagnostics(t, read.Diagnostics)
			requireKnownWithID(t, typ, read.NewState, tt.id)

			deleted, err := provider.ApplyResourceChange(ctx, &tfprotov6.ApplyResourceChangeRequest{
				TypeName: tt.typeName, PriorState: read.NewState, PlannedState: prior, Config: prior,
			})
			require.NoError(t, err)
			require.NoError(t, ctx.Err(), "delete should not wait after the API refused it")
			require.Len(t, deleted.Diagnostics, 1)
			require.Contains(t, deleted.Diagnostics[0].Detail, "409")
			requireKnownWithID(t, typ, deleted.NewState, tt.id)
		})
	}
}

// newFakeAPI accepts creates, refuses deletes and, while refuseStatusChecks is set, refuses to read the resource.
func newFakeAPI(t *testing.T, created string, refuseStatusChecks *atomic.Bool) *httptest.Server {
	t.Helper()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		status, body := http.StatusOK, created
		switch {
		case r.URL.Path == "/1.3/account":
			body = `{"account": {"username": "test", "credits": 1}}`
		case strings.HasPrefix(r.URL.Path, "/1.3/network/"):
			body = `{"network": {"uuid": "` + networkID + `", "ip_networks": {"ip_network": [{"address": "10.0.0.0/24", "family": "IPv4"}]}}}`
		case r.Method == http.MethodPost:
			status = http.StatusCreated
		case r.Method == http.MethodDelete:
			status, body = http.StatusConflict, `{}`
		case refuseStatusChecks.Load():
			status, body = http.StatusForbidden, `{}`
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)

	return srv
}

func newProvider(ctx context.Context, t *testing.T, typeName string) (tfprotov6.ProviderServer, tftypes.Type) {
	t.Helper()

	provider := providerserver.NewProtocol6(upcloud.New())()
	schemas, err := provider.GetProviderSchema(ctx, &tfprotov6.GetProviderSchemaRequest{})
	require.NoError(t, err)

	configured, err := provider.ConfigureProvider(ctx, &tfprotov6.ConfigureProviderRequest{
		Config: &tfprotov6.DynamicValue{JSON: []byte(`{"token": "test"}`)},
	})
	require.NoError(t, err)
	requireNoDiagnostics(t, configured.Diagnostics)

	return provider, schemas.ResourceSchemas[typeName].ValueType()
}

func dynamicValue(t *testing.T, typ tftypes.Type, value tftypes.Value) *tfprotov6.DynamicValue {
	t.Helper()

	dv, err := tfprotov6.NewDynamicValue(typ, value)
	require.NoError(t, err)

	return &dv
}

func requireNoDiagnostics(t *testing.T, diagnostics []*tfprotov6.Diagnostic) {
	t.Helper()

	for _, d := range diagnostics {
		t.Fatalf("unexpected diagnostic: %s: %s", d.Summary, d.Detail)
	}
}

func requireKnownWithID(t *testing.T, typ tftypes.Type, state *tfprotov6.DynamicValue, id string) {
	t.Helper()

	value, err := state.Unmarshal(typ)
	require.NoError(t, err)
	require.False(t, value.IsNull(), "resource is missing from the state")
	require.True(t, value.IsFullyKnown(), "state has unknown values")

	var attributes map[string]tftypes.Value
	require.NoError(t, value.As(&attributes))
	var got string
	require.NoError(t, attributes["id"].As(&got))
	require.Equal(t, id, got)
}
