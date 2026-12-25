package main

import (
	"regexp"
	"sync"
	"testing"
)

var generatedNodeIDPattern = regexp.MustCompile(`^node-[0-9a-f]{16}$`)

// Generated node IDs must not depend on the clock: many generated at once,
// well inside one clock tick, are all different.
func TestGeneratedNodeIDsAreUniqueWhenGeneratedTogether(t *testing.T) {
	const generatorCount = 64
	const idsPerGenerator = 2000

	generatedIDs := make([][]string, generatorCount)
	var generators sync.WaitGroup
	for generatorIndex := range generatedIDs {
		generators.Add(1)
		go func() {
			defer generators.Done()
			ids := make([]string, idsPerGenerator)
			for idIndex := range ids {
				ids[idIndex] = newGeneratedNodeID()
			}
			generatedIDs[generatorIndex] = ids
		}()
	}
	generators.Wait()

	seen := make(map[string]bool, generatorCount*idsPerGenerator)
	for _, ids := range generatedIDs {
		for _, nodeID := range ids {
			if !generatedNodeIDPattern.MatchString(nodeID) {
				t.Fatalf("generated node ID %q does not match %s", nodeID, generatedNodeIDPattern)
			}
			if seen[nodeID] {
				t.Fatalf("node ID %q was generated twice", nodeID)
			}
			seen[nodeID] = true
		}
	}
}
