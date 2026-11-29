// Copyright 2026 The NATS Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package nats

import (
	"math"
	"strconv"
	"testing"
)

// parseInt64 documents -1 as its error result. A decimal field long enough
// to overflow int64 used to wrap around instead: 18446744073709551621
// (2^64 + 5) parsed as 5 and 18446744073709551616 (2^64) as 0, so a MSG or
// HMSG frame could be accepted with a sid, header size or total size that
// is completely different from the one on the wire.
func TestParseInt64(t *testing.T) {
	tests := []struct {
		name     string
		given    string
		expected int64
	}{
		{name: "zero", given: "0", expected: 0},
		{name: "small value", given: "42", expected: 42},
		{name: "leading zeros", given: "00042", expected: 42},
		{name: "max int64", given: strconv.FormatInt(math.MaxInt64, 10), expected: math.MaxInt64},
		{name: "max int64 minus one digit run", given: "922337203685477580", expected: 922337203685477580},
		{name: "empty", given: "", expected: -1},
		{name: "not a number", given: "abc", expected: -1},
		{name: "negative", given: "-1", expected: -1},
		{name: "embedded space", given: "4 2", expected: -1},
		{name: "max int64 + 1, overflow", given: "9223372036854775808", expected: -1},
		{name: "2^64, overflow to zero", given: "18446744073709551616", expected: -1},
		{name: "2^64 + 5, overflow to small value", given: "18446744073709551621", expected: -1},
		{name: "all nines, overflow", given: "99999999999999999999999999", expected: -1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if res := parseInt64([]byte(test.given)); res != test.expected {
				t.Fatalf("Invalid result for %q; want: %d; got: %d", test.given, test.expected, res)
			}
		})
	}
}

func TestProcessMsgArgsOverflow(t *testing.T) {
	tests := []struct {
		name    string
		arg     string
		wantErr bool
		size    int
	}{
		{name: "no reply", arg: "foo 1 5", size: 5},
		{name: "with reply", arg: "foo 1 bar 5", size: 5},
		{name: "zero size", arg: "foo 1 0", size: 0},
		{name: "max int64 size", arg: "foo 1 9223372036854775807", size: math.MaxInt},
		{name: "size overflows to small value", arg: "foo 1 18446744073709551621", wantErr: true},
		{name: "size overflows to zero", arg: "foo 1 18446744073709551616", wantErr: true},
		{name: "sid overflows", arg: "foo 18446744073709551621 5", wantErr: true},
		{name: "size not a number", arg: "foo 1 abc", wantErr: true},
		{name: "missing size", arg: "foo 1", wantErr: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			nc := &Conn{ps: &parseState{hdr: -1}}
			err := nc.processMsgArgs([]byte(test.arg))
			if test.wantErr {
				if err == nil {
					t.Fatalf("Expected error for arg %q, got none (size=%d)", test.arg, nc.ps.ma.size)
				}
				return
			}
			if err != nil {
				t.Fatalf("Unexpected error for arg %q: %v", test.arg, err)
			}
			if nc.ps.ma.size != test.size {
				t.Fatalf("Invalid size for arg %q; want: %d; got: %d", test.arg, test.size, nc.ps.ma.size)
			}
			// A second call on the same connection must parse cleanly too.
			if err := nc.processMsgArgs([]byte("foo 2 3")); err != nil {
				t.Fatalf("Unexpected error on repeated call: %v", err)
			}
			if nc.ps.ma.sid != 2 || nc.ps.ma.size != 3 {
				t.Fatalf("Invalid state after repeated call: sid=%d size=%d", nc.ps.ma.sid, nc.ps.ma.size)
			}
		})
	}
}

func TestProcessHeaderMsgArgsOverflow(t *testing.T) {
	tests := []struct {
		name    string
		arg     string
		wantErr bool
		hdr     int
		size    int
	}{
		{name: "no reply", arg: "foo 1 5 10", hdr: 5, size: 10},
		{name: "with reply", arg: "foo 1 bar 5 10", hdr: 5, size: 10},
		{name: "header fills whole message", arg: "foo 1 10 10", hdr: 10, size: 10},
		{name: "header bigger than total", arg: "foo 1 11 10", wantErr: true},
		{name: "header overflows to small value", arg: "foo 1 18446744073709551621 18446744073709551626", wantErr: true},
		{name: "total overflows to small value", arg: "foo 1 5 18446744073709551621", wantErr: true},
		{name: "sid overflows", arg: "foo 18446744073709551621 5 10", wantErr: true},
		{name: "total not a number", arg: "foo 1 5 abc", wantErr: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			nc := &Conn{ps: &parseState{hdr: 0}}
			err := nc.processHeaderMsgArgs([]byte(test.arg))
			if test.wantErr {
				if err == nil {
					t.Fatalf("Expected error for arg %q, got none (hdr=%d size=%d)", test.arg, nc.ps.ma.hdr, nc.ps.ma.size)
				}
				return
			}
			if err != nil {
				t.Fatalf("Unexpected error for arg %q: %v", test.arg, err)
			}
			if nc.ps.ma.hdr != test.hdr || nc.ps.ma.size != test.size {
				t.Fatalf("Invalid hdr/size for arg %q; want: %d/%d; got: %d/%d",
					test.arg, test.hdr, test.size, nc.ps.ma.hdr, nc.ps.ma.size)
			}
		})
	}
}

// End to end through the protocol parser: an overflowing size must fail the
// parse instead of delivering a message with a wrapped length, while valid
// frames, including one split across two reads, still parse.
func TestParseOverflowFrameRejected(t *testing.T) {
	nc := &Conn{ps: &parseState{}}
	if err := nc.parse([]byte("MSG foo 1 18446744073709551621\r\nhello\r\n")); err == nil {
		t.Fatal("Expected parse error for MSG with overflowing size")
	}

	nc = &Conn{ps: &parseState{}}
	if err := nc.parse([]byte("HMSG foo 1 18446744073709551621 18446744073709551626\r\nhello\r\n")); err == nil {
		t.Fatal("Expected parse error for HMSG with overflowing header size")
	}

	// Valid frame for an unknown subscription: parsed and dropped.
	nc = &Conn{ps: &parseState{}}
	if err := nc.parse([]byte("MSG foo 1 5\r\nhello\r\n")); err != nil {
		t.Fatalf("Unexpected parse error for valid MSG: %v", err)
	}
	if nc.ps.state != OP_START {
		t.Fatalf("Invalid parser state after valid MSG; want: %d; got: %d", OP_START, nc.ps.state)
	}

	// Valid frame split across two reads.
	nc = &Conn{ps: &parseState{}}
	if err := nc.parse([]byte("MSG foo 1 5\r\nhel")); err != nil {
		t.Fatalf("Unexpected parse error for split MSG, first part: %v", err)
	}
	if err := nc.parse([]byte("lo\r\n")); err != nil {
		t.Fatalf("Unexpected parse error for split MSG, second part: %v", err)
	}
	if nc.ps.state != OP_START {
		t.Fatalf("Invalid parser state after split MSG; want: %d; got: %d", OP_START, nc.ps.state)
	}
}
