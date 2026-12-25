package buildinfo

import (
	"runtime/debug"
	"testing"
)

func TestResolveVersion(t *testing.T) {
	stamped := &debug.BuildInfo{Main: debug.Module{Version: "v0.0.0-20261219190306-351d99a95190"}}
	unstamped := &debug.BuildInfo{Main: debug.Module{Version: "(devel)"}}
	for _, testCase := range []struct {
		name      string
		linked    string
		buildInfo *debug.BuildInfo
		want      string
	}{
		{"linked value wins", "v1.2.3", stamped, "v1.2.3"},
		{"toolchain stamp", "", stamped, "v0.0.0-20261219190306-351d99a95190"},
		{"unstamped build", "", unstamped, "devel"},
		{"empty module version", "", &debug.BuildInfo{}, "devel"},
		{"no build info", "", nil, "devel"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			if got := resolveVersion(testCase.linked, testCase.buildInfo); got != testCase.want {
				t.Errorf("resolveVersion = %q, want %q", got, testCase.want)
			}
		})
	}
}

func TestVersionIsNeverEmpty(t *testing.T) {
	if Version() == "" {
		t.Fatal("Version() returned an empty string")
	}
}
