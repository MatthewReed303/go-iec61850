// SPDX-License-Identifier: MIT

// Package panicval renders the value of a recovered panic for a log line
// or an error without calling methods of the application's types.
//
// A panic value raised by application code may be of an application type
// whose String, Error, Format or LogValue method is itself application
// code: it may block, panic again or call back into the library. The
// library logs and reports the value where the application cannot be
// waited for, so it renders only what it can render without such a call.
package panicval

import (
	"fmt"
	"reflect"
)

// String returns a rendering of v that calls no method of an application
// type:
//   - a string, a bool or a number is rendered as its value;
//   - an error or value of the Go runtime or of the standard errors and
//     fmt packages (a runtime error, errors.New, fmt.Errorf) is rendered
//     by its Error method, which only returns the stored text;
//   - any other value is rendered as its type, for example
//     "panic value of type *app.Fault".
func String(v any) string {
	switch x := v.(type) {
	case nil:
		return "nil"
	case string:
		return x
	case bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, uintptr,
		float32, float64, complex64, complex128:
		return fmt.Sprint(x)
	case error:
		if trustedPackage(reflect.TypeOf(x)) {
			return x.Error()
		}
	}
	return fmt.Sprintf("panic value of type %T", v)
}

// trustedPackage reports whether t, or the type t points to, is declared
// in a standard package whose errors only return stored text.
func trustedPackage(t reflect.Type) bool {
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	switch t.PkgPath() {
	case "runtime", "errors", "fmt":
		return true
	}
	return false
}
