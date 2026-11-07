package main

import (
	"errors"
	"strings"
	"testing"
)

func TestRunRejectsMissingCommand(t *testing.T) {
	err := run(nil)
	if err == nil {
		t.Fatal("run() error = nil, want usage error")
	}
	if !errors.Is(err, errUsage) {
		t.Fatalf("run() error = %v, want usage error", err)
	}
}

func TestRunRejectsUnknownCommand(t *testing.T) {
	err := run([]string{"foo"})
	if err == nil {
		t.Fatal("run() error = nil, want usage error")
	}
	if !errors.Is(err, errUsage) {
		t.Fatalf("run() error = %v, want usage error", err)
	}
	if !strings.Contains(err.Error(), "foo") {
		t.Fatalf("run() error = %q, want it to contain the unknown command", err)
	}
}
