// Package fakeglue names the in-memory Glue fake for the integration
// scenarios. The fake itself lives in the library module, so the library
// tests and these scenarios share one implementation.
package fakeglue

import "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/gluefake"

// Fake is the stateful in-memory Glue client.
type Fake = gluefake.Fake

// New returns an empty Fake.
var New = gluefake.New
