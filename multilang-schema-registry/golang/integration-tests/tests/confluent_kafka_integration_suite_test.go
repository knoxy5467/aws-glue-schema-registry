//go:build integration && confluent

package integration_tests

import "testing"

// TestConfluentKafkaIntegrationSuite runs the confluent cells.
func TestConfluentKafkaIntegrationSuite(t *testing.T) { runTransportCells(t, "confluent") }
