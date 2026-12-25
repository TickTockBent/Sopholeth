//go:build race

package main

// raceDetectorEnabled lets process-level tests build the node binary with
// the race detector when the tests themselves run under it.
const raceDetectorEnabled = true
