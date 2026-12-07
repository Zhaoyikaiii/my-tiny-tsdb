package fsutil

import (
	"os"
	"path/filepath"
	"testing"
)

func TestWriteFileAtomically(tb *testing.T) {
	dir := tb.TempDir()
	target := filepath.Join(dir, "nested", "parts.json")
	payload := []byte(`["part_1","part_2"]`)

	if err := WriteFileAtomically(target, payload); err != nil {
		tb.Fatalf("WriteFileAtomically failed: %v", err)
	}
	got, err := os.ReadFile(target)
	if err != nil {
		tb.Fatalf("ReadFile failed: %v", err)
	}
	if string(got) != string(payload) {
		tb.Fatalf("unexpected file content: got %q, want %q", got, payload)
	}

	entries, err := os.ReadDir(filepath.Dir(target))
	if err != nil {
		tb.Fatalf("ReadDir failed: %v", err)
	}
	if len(entries) != 1 || entries[0].Name() != "parts.json" {
		tb.Fatalf("unexpected directory entries: %v", entries)
	}
}

func TestMkdirAllFailIfExist(tb *testing.T) {
	dir := tb.TempDir()
	target := filepath.Join(dir, "a", "b")
	if err := MkdirAllFailIfExist(target); err != nil {
		tb.Fatalf("first MkdirAllFailIfExist failed: %v", err)
	}
	if !IsPathExist(target) {
		tb.Fatalf("expected %q to exist", target)
	}
	if err := MkdirAllFailIfExist(target); err == nil {
		tb.Fatalf("expected second MkdirAllFailIfExist to fail")
	}
}

func TestLockDir(tb *testing.T) {
	dir := tb.TempDir()
	firstLock, err := LockDir(dir)
	if err != nil {
		tb.Fatalf("first LockDir failed: %v", err)
	}
	if _, err := LockDir(dir); err == nil {
		tb.Fatalf("expected second LockDir while locked to fail")
	}
	if err := firstLock.Unlock(); err != nil {
		tb.Fatalf("Unlock failed: %v", err)
	}
	secondLock, err := LockDir(dir)
	if err != nil {
		tb.Fatalf("LockDir after unlock failed: %v", err)
	}
	if err := secondLock.Unlock(); err != nil {
		tb.Fatalf("second Unlock failed: %v", err)
	}
}

func TestRemoveDirAtomically(tb *testing.T) {
	dir := tb.TempDir()
	target := filepath.Join(dir, "part_0001")
	if err := MkdirAllFailIfExist(target); err != nil {
		tb.Fatalf("MkdirAllFailIfExist failed: %v", err)
	}
	if err := WriteFileAtomically(filepath.Join(target, "meta.json"), []byte("{}")); err != nil {
		tb.Fatalf("WriteFileAtomically failed: %v", err)
	}
	if err := RemoveDirAtomically(target); err != nil {
		tb.Fatalf("RemoveDirAtomically failed: %v", err)
	}
	if IsPathExist(target) {
		tb.Fatalf("expected %q to be removed", target)
	}
}
