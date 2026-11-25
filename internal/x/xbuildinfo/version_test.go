package xbuildinfo_test

import (
	"runtime/debug"
	"testing"

	. "github.com/dogmatiq/runkit/internal/x/xbuildinfo"
)

func TestVersionOfPackage(t *testing.T) {
	info := &debug.BuildInfo{
		Main: debug.Module{
			Path:    "example.com/app",
			Version: "v1.0.0",
		},
		Deps: []*debug.Module{
			{
				Path:    "example.com/lib",
				Version: "v2.0.0",
			},
			{
				Path:    "example.com/lib/sub",
				Version: "v3.0.0",
			},
			{
				Path:    "example.com/replaced",
				Version: "v4.0.0",
				Replace: &debug.Module{
					Path:    "example.com/fork",
					Version: "v4.1.0",
				},
			},
			{
				Path:    "example.com/local",
				Version: "v5.0.0",
				Replace: &debug.Module{
					Path: "../local",
				},
			},
			{
				Path:    "example.com/unversioned",
				Version: "(devel)",
			},
		},
	}

	// Info is the build info of the case, or the shared info if it is nil.
	cases := []struct {
		Name    string
		Info    *debug.BuildInfo
		PkgPath string
		Want    string
	}{
		{
			Name:    "the main package",
			PkgPath: "main",
			Want:    "v1.0.0",
		},
		{
			Name:    "a package of the main module",
			PkgPath: "example.com/app/internal/widget",
			Want:    "v1.0.0",
		},
		{
			Name:    "the root package of a module",
			PkgPath: "example.com/lib",
			Want:    "v2.0.0",
		},
		{
			Name:    "a package of a dependency",
			PkgPath: "example.com/lib/widget",
			Want:    "v2.0.0",
		},
		{
			Name:    "a package of a module inside another module's path",
			PkgPath: "example.com/lib/sub/widget",
			Want:    "v3.0.0",
		},
		{
			Name:    "a path that only begins with a module's path",
			PkgPath: "example.com/library",
			Want:    "",
		},
		{
			Name:    "a module that the build replaced with another",
			PkgPath: "example.com/replaced/widget",
			Want:    "v4.1.0",
		},
		{
			Name:    "a module that the build replaced with a directory",
			PkgPath: "example.com/local/widget",
			Want:    "",
		},
		{
			Name:    "a module that recorded no version",
			PkgPath: "example.com/unversioned/widget",
			Want:    "",
		},
		{
			Name:    "a package of no module in the build info",
			PkgPath: "fmt",
			Want:    "",
		},
		{
			Name: "the main package of a build that recorded no version",
			Info: &debug.BuildInfo{
				Main: debug.Module{
					Version: "(devel)",
				},
			},
			PkgPath: "main",
			Want:    "",
		},
		{
			Name: "a package with no path, in a build whose main module has none",
			Info: &debug.BuildInfo{
				Main: debug.Module{
					Version: "v1.0.0",
				},
			},
			PkgPath: "",
			Want:    "",
		},
	}

	for _, tc := range cases {
		t.Run(tc.Name, func(t *testing.T) {
			i := tc.Info
			if i == nil {
				i = info
			}

			if got := VersionOfPackage(i, tc.PkgPath); got != tc.Want {
				t.Fatalf("unexpected version: got %q, want %q", got, tc.Want)
			}
		})
	}
}
