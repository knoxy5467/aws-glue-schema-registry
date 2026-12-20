package gsrserde

import (
	"context"
	"fmt"
	"sync"

	"github.com/aws/aws-sdk-go-v2/service/glue"
)

// ErrClosed is returned when a closed encoder or decoder would call Glue. It
// wraps ErrGSR.
var ErrClosed = fmt.Errorf("%w: closed", ErrGSR)

// closeGate admits Glue calls until close is called. Each admitted call holds
// the read side of the lock until it returns. So close waits for admitted
// calls to finish, and no call is admitted after close returns.
type closeGate struct {
	mu     sync.RWMutex
	closed bool
}

// enter admits a call. It returns false when the gate is closed. When it
// returns true the caller must call exit.
func (g *closeGate) enter() bool {
	g.mu.RLock()
	if g.closed {
		g.mu.RUnlock()
		return false
	}
	return true
}

func (g *closeGate) exit() { g.mu.RUnlock() }

// close blocks until every admitted call has returned, then refuses new ones.
func (g *closeGate) close() {
	g.mu.Lock()
	g.closed = true
	g.mu.Unlock()
}

// closableClient refuses every call once its gate is closed. A call admitted
// before Close holds the gate until Glue returns. Close does not return while
// a Glue request is in flight. No request starts after it returns.
type closableClient struct {
	GlueClient
	closed *closeGate
}

func newClosableClient(client GlueClient, closed *closeGate) GlueClient {
	return closableClient{GlueClient: client, closed: closed}
}

func (c closableClient) GetSchemaByDefinition(ctx context.Context, in *glue.GetSchemaByDefinitionInput, optFns ...func(*glue.Options)) (*glue.GetSchemaByDefinitionOutput, error) {
	if !c.closed.enter() {
		return nil, ErrClosed
	}
	defer c.closed.exit()
	return c.GlueClient.GetSchemaByDefinition(ctx, in, optFns...)
}

func (c closableClient) GetSchemaVersion(ctx context.Context, in *glue.GetSchemaVersionInput, optFns ...func(*glue.Options)) (*glue.GetSchemaVersionOutput, error) {
	if !c.closed.enter() {
		return nil, ErrClosed
	}
	defer c.closed.exit()
	return c.GlueClient.GetSchemaVersion(ctx, in, optFns...)
}

func (c closableClient) CreateSchema(ctx context.Context, in *glue.CreateSchemaInput, optFns ...func(*glue.Options)) (*glue.CreateSchemaOutput, error) {
	if !c.closed.enter() {
		return nil, ErrClosed
	}
	defer c.closed.exit()
	return c.GlueClient.CreateSchema(ctx, in, optFns...)
}

func (c closableClient) RegisterSchemaVersion(ctx context.Context, in *glue.RegisterSchemaVersionInput, optFns ...func(*glue.Options)) (*glue.RegisterSchemaVersionOutput, error) {
	if !c.closed.enter() {
		return nil, ErrClosed
	}
	defer c.closed.exit()
	return c.GlueClient.RegisterSchemaVersion(ctx, in, optFns...)
}

func (c closableClient) PutSchemaVersionMetadata(ctx context.Context, in *glue.PutSchemaVersionMetadataInput, optFns ...func(*glue.Options)) (*glue.PutSchemaVersionMetadataOutput, error) {
	if !c.closed.enter() {
		return nil, ErrClosed
	}
	defer c.closed.exit()
	return c.GlueClient.PutSchemaVersionMetadata(ctx, in, optFns...)
}

func (c closableClient) QuerySchemaVersionMetadata(ctx context.Context, in *glue.QuerySchemaVersionMetadataInput, optFns ...func(*glue.Options)) (*glue.QuerySchemaVersionMetadataOutput, error) {
	if !c.closed.enter() {
		return nil, ErrClosed
	}
	defer c.closed.exit()
	return c.GlueClient.QuerySchemaVersionMetadata(ctx, in, optFns...)
}

func (c closableClient) GetTags(ctx context.Context, in *glue.GetTagsInput, optFns ...func(*glue.Options)) (*glue.GetTagsOutput, error) {
	if !c.closed.enter() {
		return nil, ErrClosed
	}
	defer c.closed.exit()
	return c.GlueClient.GetTags(ctx, in, optFns...)
}
