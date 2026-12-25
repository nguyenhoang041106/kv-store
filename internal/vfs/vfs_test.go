package vfs

import (
	"os"
	"path/filepath"
	"testing"
)

func TestMkdirAll(t *testing.T) {
	base := t.TempDir()
	deep := filepath.Join(base, "a", "b", "c")
	for range 2 { // the second time it exists already
		if err := OS.MkdirAll(deep); err != nil {
			t.Fatal(err)
		}
		if info, err := os.Stat(deep); err != nil || !info.IsDir() {
			t.Fatalf("got %v, %v", info, err)
		}
	}
	file := filepath.Join(base, "file")
	if err := os.WriteFile(file, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if OS.MkdirAll(file) == nil || OS.MkdirAll(filepath.Join(file, "d")) == nil {
		t.Fatal("a file was accepted as a directory")
	}
}
