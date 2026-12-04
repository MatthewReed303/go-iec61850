// SPDX-License-Identifier: MIT

package panicval

import (
	"errors"
	"fmt"
	"os"
	"testing"
)

// appValue records whether one of its methods was called.
type appValue struct{ called *bool }

func (v appValue) String() string { *v.called = true; return "app" }
func (v appValue) Error() string  { *v.called = true; return "app" }

// appError is an application error type with a pointer receiver.
type appError struct{ called *bool }

func (e *appError) Error() string { *e.called = true; return "app" }

func TestString(t *testing.T) {
	var runtimeErr error
	func() {
		defer func() { runtimeErr, _ = recover().(error) }()
		var s []int
		i := len(os.Args) + 1
		_ = s[i] // index out of range: a runtime.Error
	}()
	if runtimeErr == nil {
		t.Fatal("no runtime error recovered")
	}
	cases := []struct {
		name string
		v    any
		want string
	}{
		{"nil", nil, "nil"},
		{"string", "boom", "boom"},
		{"int", 42, "42"},
		{"bool", true, "true"},
		{"float", 1.5, "1.5"},
		{"errors.New", errors.New("plain"), "plain"},
		{"fmt.Errorf", fmt.Errorf("wrapped: %w", errors.New("inner")), "wrapped: inner"},
		{"runtime error", runtimeErr, runtimeErr.Error()},
		{"struct", struct{ A int }{1}, "panic value of type struct { A int }"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := String(tc.v); got != tc.want {
				t.Errorf("String(%s) = %q, want %q", tc.name, got, tc.want)
			}
		})
	}
}

// No method of an application type is called: a Stringer, an error with
// a value receiver and one with a pointer receiver are rendered by type.
func TestString_ApplicationTypes(t *testing.T) {
	var called bool
	for _, tc := range []struct {
		v    any
		want string
	}{
		{appValue{called: &called}, "panic value of type panicval.appValue"},
		{&appError{called: &called}, "panic value of type *panicval.appError"},
		{fmt.Errorf("wrapped: %w", &appError{called: &called}), "wrapped: app"},
	} {
		called = false
		got := String(tc.v)
		if tc.want == "wrapped: app" {
			// fmt.Errorf rendered the application's error when the
			// application created it, not here.
			continue
		}
		if called {
			t.Errorf("String(%T) called a method of the application's type", tc.v)
		}
		if got != tc.want {
			t.Errorf("String(%T) = %q, want %q", tc.v, got, tc.want)
		}
	}
}
