package kv_test

import (
	"fmt"
	"log"
	"os"

	"github.com/nguyenhoang041106/kv-store/kv"
)

func Example() {
	dir, err := os.MkdirTemp("", "kv")
	if err != nil {
		log.Fatal(err)
	}
	defer os.RemoveAll(dir)

	db, err := kv.Open(dir, nil)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	// The write is on disk when Put returns.
	if err := db.Put([]byte("name"), []byte("Ada")); err != nil {
		log.Fatal(err)
	}

	// Read and write as one step.
	err = db.Update(func(tx *kv.Tx) error {
		old, _, err := tx.Get([]byte("name"))
		if err != nil {
			return err
		}
		tx.Put([]byte("name"), append(old, " Lovelace"...))
		return nil
	})
	if err != nil {
		log.Fatal(err)
	}

	it := db.Scan([]byte("a"), []byte("z")) // from "a" up to, not including, "z"
	defer it.Close()
	for it.Next() {
		fmt.Printf("%s = %s\n", it.Key(), it.Value())
	}
	if err := it.Err(); err != nil {
		log.Fatal(err)
	}
	// Output: name = Ada Lovelace
}
