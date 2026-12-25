package main

import (
	"regexp"
	"sync"
	"testing"
)

var generatedKeyPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// Generated keys must not depend on the clock: many generated at once, well
// inside one clock tick, are all different. A repeated key would make the
// second keyless write silently overwrite the first.
func TestGeneratedKeysAreUniqueWhenGeneratedTogether(t *testing.T) {
	const generatorCount = 64
	const keysPerGenerator = 2000

	generatedKeys := make([][]string, generatorCount)
	var generators sync.WaitGroup
	for generatorIndex := range generatedKeys {
		generators.Add(1)
		go func() {
			defer generators.Done()
			keys := make([]string, keysPerGenerator)
			for keyIndex := range keys {
				keys[keyIndex] = newKey()
			}
			generatedKeys[generatorIndex] = keys
		}()
	}
	generators.Wait()

	seen := make(map[string]bool, generatorCount*keysPerGenerator)
	for _, keys := range generatedKeys {
		for _, key := range keys {
			if !generatedKeyPattern.MatchString(key) {
				t.Fatalf("generated key %q does not match %s", key, generatedKeyPattern)
			}
			if seen[key] {
				t.Fatalf("key %q was generated twice", key)
			}
			seen[key] = true
		}
	}
}
