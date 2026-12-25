package server

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/nguyenhoang041106/kv-store/internal/resp"
	"github.com/nguyenhoang041106/kv-store/kv"
)

func TestBackupCommand(t *testing.T) {
	dir := t.TempDir()
	_, addr := start(t, nil, Config{Backups: dir})
	c := dial(t, addr)
	c.Do("SET", "a", "1")
	if v, err := c.Do("BACKUP", "monday"); err != nil || v != "OK" {
		t.Fatalf("%v %v", v, err)
	}
	c.Do("SET", "a", "2")
	db, err := kv.Open(filepath.Join(dir, "monday"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if v, _, _ := db.Get([]byte("a")); string(v) != "1" {
		t.Errorf("the backup holds %q", v)
	}
	// A client must not be able to choose a place outside the directory.
	for _, name := range []string{"", ".", "..", "../x", "/tmp/x", "a/b", `a\b`, "a\x00", "monday", strings.Repeat("x", 101)} {
		if v, err := c.Do("BACKUP", name); err == nil {
			t.Errorf("BACKUP %q: %v", name, v)
		}
	}

	_, addr = start(t, nil, Config{})
	if _, err := dial(t, addr).Do("BACKUP", "x"); err != resp.Error("ERR backups are off; start the server with -backups") {
		t.Errorf("without a directory: %v", err)
	}
}
