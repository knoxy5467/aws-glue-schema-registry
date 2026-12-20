package containerguard

import (
	"context"
	"errors"
	"net/netip"
	"os"
	"testing"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/stretchr/testify/require"
)

func binding(ip string) network.PortBinding {
	b := network.PortBinding{HostPort: "40000"}
	if ip != "" {
		b.HostIP = netip.MustParseAddr(ip)
	}
	return b
}

func TestCheckBindings(t *testing.T) {
	port := network.MustParsePort("9093/tcp")
	cases := []struct {
		name    string
		ports   network.PortMap
		wantErr bool
	}{
		{"nil map", nil, false},
		{"unpublished port", network.PortMap{port: nil}, false},
		{"loopback", network.PortMap{port: {binding("127.0.0.1")}}, false},
		{"any IPv4 address", network.PortMap{port: {binding("0.0.0.0")}}, true},
		{"any IPv6 address", network.PortMap{port: {binding("::")}}, true},
		{"no address", network.PortMap{port: {binding("")}}, true},
		{"LAN address", network.PortMap{port: {binding("10.1.2.3")}}, true},
		{"IPv6 loopback", network.PortMap{port: {binding("::1")}}, true},
		{"one bad binding among good ones", network.PortMap{port: {binding("127.0.0.1"), binding("0.0.0.0")}}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := CheckBindings(tc.ports)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
		})
	}
}

type fakeInspector struct {
	info *container.InspectResponse
	err  error
}

func (f fakeInspector) Inspect(context.Context) (*container.InspectResponse, error) {
	return f.info, f.err
}

func TestVerify(t *testing.T) {
	port := network.MustParsePort("8080/tcp")
	good := network.PortMap{port: {binding("127.0.0.1")}}
	bad := network.PortMap{port: {binding("0.0.0.0")}}
	inspectErr := errors.New("inspect failed")

	cases := []struct {
		name    string
		f       fakeInspector
		wantErr error
		wantAny bool
	}{
		{"loopback everywhere", fakeInspector{info: &container.InspectResponse{
			HostConfig:      &container.HostConfig{PortBindings: good},
			NetworkSettings: &container.NetworkSettings{Ports: good},
		}}, nil, false},
		{"no published ports", fakeInspector{info: &container.InspectResponse{}}, nil, false},
		{"requested binding on all interfaces", fakeInspector{info: &container.InspectResponse{
			HostConfig: &container.HostConfig{PortBindings: bad},
		}}, nil, true},
		{"effective binding on all interfaces", fakeInspector{info: &container.InspectResponse{
			HostConfig:      &container.HostConfig{PortBindings: good},
			NetworkSettings: &container.NetworkSettings{Ports: bad},
		}}, nil, true},
		{"host network", fakeInspector{info: &container.InspectResponse{
			HostConfig: &container.HostConfig{NetworkMode: "host"},
		}}, nil, true},
		{"inspect error", fakeInspector{err: inspectErr}, inspectErr, true},
		{"no inspect data", fakeInspector{}, nil, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := Verify(context.Background(), tc.f)
			if !tc.wantAny {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
			}
		})
	}
}

func TestDisableReaperOverridesAnEarlierValue(t *testing.T) {
	require.True(t, ReaperDisabled(), "importing the package disables the reaper")
	t.Setenv(reaperDisabledEnv, "false")
	require.False(t, ReaperDisabled())
	DisableReaper()
	require.Equal(t, "true", os.Getenv(reaperDisabledEnv))
	require.True(t, ReaperDisabled())
}
