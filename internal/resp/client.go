package resp

import (
	"net"
	"time"
)

// Client is a connection to a server. It is not safe for concurrent use.
type Client struct {
	conn net.Conn
	r    *Reader
	out  []byte
}

// Dial connects to a server.
func Dial(addr string) (*Client, error) {
	c, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return nil, err
	}
	return &Client{conn: c, r: NewReader(c, Limits{})}, nil
}

// Send adds a command to the pipeline.
func (c *Client) Send(args ...string) { c.out = AppendCommand(c.out, args...) }

// Flush sends the pipeline. One Receive per command must follow.
func (c *Client) Flush() error {
	_, err := c.conn.Write(c.out)
	c.out = c.out[:0]
	return err
}

// Receive reads one reply. An error reply is returned as an error.
func (c *Client) Receive() (any, error) {
	v, err := c.r.Reply()
	if e, ok := v.(Error); ok {
		return nil, e
	}
	return v, err
}

// Do sends one command and waits for the reply.
func (c *Client) Do(args ...string) (any, error) {
	c.Send(args...)
	if err := c.Flush(); err != nil {
		return nil, err
	}
	return c.Receive()
}

// Close closes the connection.
func (c *Client) Close() error { return c.conn.Close() }
