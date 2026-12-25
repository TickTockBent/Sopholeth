package main

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
)

// generatedNodeIDPrefix marks a node ID the node made up for itself because
// NODE_ID was not set.
const generatedNodeIDPrefix = "node-"

// generatedNodeIDBytes is the number of random bytes in a generated node ID.
// 64 bits keeps the ID short in logs and peer tables; a collision among the
// nodes of one enclave is not a practical concern at that size.
const generatedNodeIDBytes = 8

// newGeneratedNodeID returns "node-" followed by random hex. It replaces an
// ID built from the nanosecond clock, which two nodes started in the same
// clock tick would share. Since Go 1.24 crypto/rand.Read never returns an
// error, so the panic only documents the contract in case that changes.
func newGeneratedNodeID() string {
	var randomBytes [generatedNodeIDBytes]byte
	if _, err := rand.Read(randomBytes[:]); err != nil {
		panic(fmt.Sprintf("crypto/rand failed generating a node ID: %v", err))
	}
	return generatedNodeIDPrefix + hex.EncodeToString(randomBytes[:])
}
