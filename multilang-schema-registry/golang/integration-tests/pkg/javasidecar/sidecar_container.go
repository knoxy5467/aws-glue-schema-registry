//go:build integration

// Container-mode startup lives behind the integration build tag because
// testcontainers-go pulls a heavy transitive graph (Docker client, network
// plumbing) we don't want in the unit test binary.

package javasidecar

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/integration-tests/pkg/containerguard"
)

const (
	defaultContainerImage = "gsr-go-it-java-sidecar:latest"
	defaultContainerPort  = 8080
)

// terminateTimeout bounds each explicit container termination. The context
// that started the container may already be cancelled, so termination runs on
// a fresh one.
const terminateTimeout = 30 * time.Second

func terminateContainer(c testcontainers.Container) error {
	stopCtx, cancel := context.WithTimeout(context.Background(), terminateTimeout)
	defer cancel()
	return c.Terminate(stopCtx)
}

func startContainer(ctx context.Context, opts Options) (*Sidecar, error) {
	// The reaper publishes a port on every interface, so it stays off. This
	// launcher terminates the container itself on every path it controls.
	containerguard.DisableReaper()

	image := opts.Image
	if image == "" {
		image = defaultContainerImage
	}
	port := opts.ContainerPort
	if port == 0 {
		port = defaultContainerPort
	}
	natPortStr := fmt.Sprintf("%d/tcp", port)

	req := testcontainers.ContainerRequest{
		Image:        image,
		ExposedPorts: []string{natPortStr},
		// Publish the sidecar port on loopback only. It serves unauthenticated
		// endpoints that use the caller's AWS credentials.
		HostConfigModifier: func(hc *container.HostConfig) {
			hc.PortBindings = network.PortMap{
				network.MustParsePort(natPortStr): {{HostIP: netip.MustParseAddr("127.0.0.1"), HostPort: "0"}},
			}
		},
		WaitingFor: wait.ForHTTP("/health").
			WithPort(natPortStr).
			WithStartupTimeout(opts.StartTimeout),
	}
	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: req,
		Started:          true,
	})
	if err != nil {
		// A failed readiness check can still return a running container.
		if c != nil {
			err = errors.Join(err, terminateContainer(c))
		}
		return nil, fmt.Errorf("javasidecar: container start: %w", err)
	}

	// Refuse a container that is reachable from outside this host.
	if err := containerguard.Verify(ctx, c); err != nil {
		return nil, fmt.Errorf("javasidecar: container start: %w", errors.Join(err, terminateContainer(c)))
	}

	host, err := c.Host(ctx)
	if err != nil {
		return nil, fmt.Errorf("javasidecar: container host: %w", errors.Join(err, terminateContainer(c)))
	}
	mapped, err := c.MappedPort(ctx, natPortStr)
	if err != nil {
		return nil, fmt.Errorf("javasidecar: container mapped port: %w", errors.Join(err, terminateContainer(c)))
	}

	stop := func(stopCtx context.Context) error {
		if err := c.Terminate(stopCtx); err != nil && !errors.Is(err, context.Canceled) {
			return err
		}
		return nil
	}

	sc := &Sidecar{
		baseURL: fmt.Sprintf("http://%s:%s", host, mapped.Port()),
		client:  opts.HTTPClient,
		mode:    ModeContainer,
		stop:    stop,
	}
	// WaitingFor.ForHTTP already polled /health; one extra ping ensures the
	// container-network -> host port mapping is also live before the test
	// fires its first request.
	if err := waitHealthy(ctx, sc, 5*time.Second); err != nil {
		_ = sc.Stop(context.Background())
		return nil, fmt.Errorf("javasidecar: container never became healthy: %w", err)
	}
	return sc, nil
}
