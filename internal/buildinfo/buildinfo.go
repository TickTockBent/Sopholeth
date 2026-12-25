// Package buildinfo reports the version of the running binary. Every
// binary in this module reads it from here, so the node's MCP serverInfo
// and `soph version` cannot drift apart.
package buildinfo

import "runtime/debug"

// developmentVersion is reported when the build carries no version at all:
// a build outside a version-control checkout with no linker value, such as
// `go test` or a Docker build without the VERSION build argument.
const developmentVersion = "devel"

// linkedVersion is set at link time by release builds:
//
//	go build -ldflags "-X sopholeth/internal/buildinfo.linkedVersion=v1.2.3"
//
// The Docker image sets it from the VERSION build argument, because the
// build context excludes .git and the toolchain has nothing to stamp.
var linkedVersion string

// Version returns the linked version when one was set. Otherwise it returns
// the module version the Go toolchain stamped from version control (a plain
// `go build` in a checkout gives a pseudo-version such as
// v0.0.0-20261219190306-351d99a95190, with +dirty for a modified tree), and
// "devel" when neither exists.
func Version() string {
	buildInfo, _ := debug.ReadBuildInfo()
	return resolveVersion(linkedVersion, buildInfo)
}

func resolveVersion(linked string, buildInfo *debug.BuildInfo) string {
	if linked != "" {
		return linked
	}
	if buildInfo != nil && buildInfo.Main.Version != "" && buildInfo.Main.Version != "(devel)" {
		return buildInfo.Main.Version
	}
	return developmentVersion
}
