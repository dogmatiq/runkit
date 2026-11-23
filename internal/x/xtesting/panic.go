package xtesting

import "testing"

// ExpectPanic asserts that calling fn panics.
func ExpectPanic(t testing.TB, fn func()) {
	t.Helper()

	defer func() {
		if recover() == nil {
			t.Fatal("expected a panic")
		}
	}()

	fn()
}
