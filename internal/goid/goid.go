// SPDX-License-Identifier: MIT

// Package goid returns the identifier of the calling goroutine.
//
// The GOOSE subscription and the R-GOOSE/R-SV transport run user code (the
// Handler, OnReject) on a goroutine of their own and wait for that
// goroutine in Close. A Close called from such a callback would wait for
// itself; with the identifier the goroutine can tell that it is the one
// Close would wait for. It is used once per Close and once when such a
// goroutine starts (an observation lane starts one per burst; it reads
// its identifier with Into, which does not allocate).
package goid

import (
	"bytes"
	"runtime"
)

// ID returns the identifier of the calling goroutine, 0 if the runtime
// does not report it.
func ID() uint64 {
	var buf [64]byte
	return parse(buf[:runtime.Stack(buf[:], false)])
}

// Into is ID with buf as its scratch space: the stack buffer escapes,
// so a caller that keeps buf avoids an allocation per call. buf must not
// be used by two goroutines at once.
func Into(buf *[64]byte) uint64 {
	return parse(buf[:runtime.Stack(buf[:], false)])
}

// parse reads the identifier from the first line of a goroutine's stack:
// "goroutine 12 [running]:". It returns 0 for anything else.
func parse(stack []byte) uint64 {
	rest, ok := bytes.CutPrefix(stack, []byte("goroutine "))
	if !ok {
		return 0
	}
	const maxID = 1<<64 - 1
	var id uint64
	for i, c := range rest {
		if c == ' ' && i > 0 {
			return id
		}
		if c < '0' || c > '9' {
			return 0
		}
		d := uint64(c - '0')
		if id > (maxID-d)/10 {
			return 0 // does not fit
		}
		id = id*10 + d
	}
	return 0
}
