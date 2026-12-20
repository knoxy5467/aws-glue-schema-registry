// Package containerguard holds the safety rules every integration container
// must follow. The suite starts a plaintext Kafka broker and a sidecar that
// serves unauthenticated endpoints, so neither may be reachable from other
// machines.
//
// Two rules apply.
//
// First, the Testcontainers reaper is disabled. It publishes its control
// port on every host interface. The library offers no way to bind that port
// to loopback.
//
// Second, every host port binding of a started container must be on the
// loopback address.
//
// With the reaper off, nothing removes a container whose owner dies before
// its cleanup runs. Launchers must therefore terminate their containers
// explicitly. They must do so on every exit path they control.
package containerguard

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"sort"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
)

// reaperDisabledEnv is the variable Testcontainers reads, once, before it
// starts the first container. The value overrides any properties file.
const reaperDisabledEnv = "TESTCONTAINERS_RYUK_DISABLED"

// loopback is the only host address a container port may be published on.
var loopback = netip.MustParseAddr("127.0.0.1")

// init runs before Testcontainers can read its configuration, because every
// package that starts containers imports this one.
func init() { DisableReaper() }

// DisableReaper turns the Testcontainers reaper off for this process. It is
// safe to call more than once. Call it before the first container starts.
func DisableReaper() {
	_ = os.Setenv(reaperDisabledEnv, "true")
}

// ReaperDisabled reports whether the process is set to run without the reaper.
func ReaperDisabled() bool {
	return os.Getenv(reaperDisabledEnv) == "true"
}

// CheckBindings returns an error for every host port binding that is not on
// loopback. A binding with no host address means every interface. It fails
// too. A nil or empty map passes.
func CheckBindings(ports network.PortMap) error {
	var errs []error
	keys := make([]network.Port, 0, len(ports))
	for p := range ports {
		keys = append(keys, p)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i].String() < keys[j].String() })
	for _, p := range keys {
		for _, b := range ports[p] {
			if b.HostIP != loopback {
				errs = append(errs, fmt.Errorf("container port %s is published on host address %q, want %s", p, b.HostIP, loopback))
			}
		}
	}
	return errors.Join(errs...)
}

// inspector is the part of a started container that Verify reads.
type inspector interface {
	Inspect(ctx context.Context) (*container.InspectResponse, error)
}

// Verify inspects a started container. It rejects the container unless every
// published host port is on 127.0.0.1 and it avoids the host network.
// Callers must terminate the container when Verify returns an error.
func Verify(ctx context.Context, c inspector) error {
	info, err := c.Inspect(ctx)
	if err != nil {
		return fmt.Errorf("containerguard: inspect: %w", err)
	}
	if info == nil {
		return errors.New("containerguard: inspect returned no data")
	}
	var errs []error
	if info.HostConfig != nil {
		if info.HostConfig.NetworkMode == "host" {
			errs = append(errs, errors.New("container uses the host network"))
		}
		errs = append(errs, CheckBindings(info.HostConfig.PortBindings))
	}
	if info.NetworkSettings != nil {
		errs = append(errs, CheckBindings(info.NetworkSettings.Ports))
	}
	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("containerguard: %w", err)
	}
	return nil
}
