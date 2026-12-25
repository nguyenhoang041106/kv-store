// Command kvctl talks to a server and inspects database directories.
package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"strconv"

	"github.com/nguyenhoang041106/kv-store/internal/resp"
	"github.com/nguyenhoang041106/kv-store/kv"
)

const usage = `usage:
  kvctl [-addr host:port] do COMMAND [argument ...]   send one command to a server
  kvctl check DIRECTORY                               verify a database that is not in use
`

func main() {
	addr := flag.String("addr", "127.0.0.1:7379", "server `address`")
	flag.Usage = func() { fmt.Fprint(os.Stderr, usage) }
	flag.Parse()
	args := flag.Args()
	var err error
	switch {
	case len(args) >= 2 && args[0] == "do":
		err = do(*addr, args[1:])
	case len(args) == 2 && args[0] == "check":
		if _, err = os.Stat(args[1]); err == nil {
			err = kv.Check(args[1])
		}
		if err == nil {
			fmt.Println("ok")
		}
	default:
		flag.Usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "kvctl:", err)
		if errors.Is(err, kv.ErrCorrupt) {
			os.Exit(3)
		}
		os.Exit(1)
	}
}

func do(addr string, args []string) error {
	c, err := resp.Dial(addr)
	if err != nil {
		return err
	}
	defer c.Close()
	v, err := c.Do(args...)
	if err != nil {
		return err
	}
	show(v)
	return nil
}

func show(v any) {
	switch v := v.(type) {
	case nil:
		fmt.Println("(nil)")
	case []byte:
		if len(v) > 0 && v[0] == '#' { // INFO
			fmt.Print(string(v))
			return
		}
		fmt.Println(strconv.Quote(string(v)))
	case []any:
		if len(v) == 0 {
			fmt.Println("(empty)")
		}
		for _, e := range v {
			show(e)
		}
	default:
		fmt.Println(v)
	}
}
