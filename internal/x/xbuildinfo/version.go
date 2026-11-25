// Package xbuildinfo extends [debug/buildinfo] with the versions of the modules
// that make up a binary.
package xbuildinfo

import (
	"runtime/debug"
	"strings"
)

// VersionOfPackage returns the version of the module that provides the package
// with the given path, as the build info records it. It is empty if the build
// recorded none.
//
// The package path is the one that [reflect.Type.PkgPath] returns, so the
// package of the main program has the path "main".
//
// The module of a package is the one whose path is the longest prefix of the
// package's path. When a build replaces a module, the version is the
// replacement's. The version is empty if the replacement is a directory.
//
// A version of "(devel)" means that the build recorded none.
func VersionOfPackage(info *debug.BuildInfo, pkgPath string) string {
	module := moduleOf(info, pkgPath)
	if module == nil {
		return ""
	}

	if module.Replace != nil {
		module = module.Replace
	}

	if module.Version == "(devel)" {
		return ""
	}

	return module.Version
}

// moduleOf returns the module that provides the package with the given path,
// or nil if the build info lists none.
func moduleOf(info *debug.BuildInfo, pkgPath string) *debug.Module {
	if pkgPath == "main" {
		return &info.Main
	}

	var found *debug.Module

	main := []*debug.Module{&info.Main}

	for _, m := range append(main, info.Deps...) {
		if m.Path == "" {
			continue
		}

		if pkgPath != m.Path && !strings.HasPrefix(pkgPath, m.Path+"/") {
			continue
		}

		if found == nil || len(m.Path) > len(found.Path) {
			found = m
		}
	}

	return found
}
