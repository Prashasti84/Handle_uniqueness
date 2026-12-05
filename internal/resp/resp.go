// Package resp is a minimal Redis client (RESP2) built on the standard library.
// It supports exactly what this service needs: single commands and pipelines
// over a small connection pool.
package resp

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"time"
)

// Nil is returned for a Redis nil reply.
var Nil = errors.New("redis: nil")

// Error is an error reply from Redis.
type Error string

func (e Error) Error() string { return "redis: " + string(e) }

type Client struct {
	addr    string
	pool    chan *conn
	timeout time.Duration
}

type conn struct {
	c net.Conn
	r *bufio.Reader
	w *bufio.Writer
}

// New creates a client with up to poolSize idle connections.
func New(addr string, poolSize int) *Client {
	return &Client{addr: addr, pool: make(chan *conn, poolSize), timeout: 2 * time.Second}
}

func (c *Client) get(ctx context.Context) (*conn, error) {
	select {
	case cn := <-c.pool:
		return cn, nil
	default:
	}
	d := net.Dialer{Timeout: c.timeout}
	nc, err := d.DialContext(ctx, "tcp", c.addr)
	if err != nil {
		return nil, err
	}
	return &conn{c: nc, r: bufio.NewReader(nc), w: bufio.NewWriter(nc)}, nil
}

func (c *Client) put(cn *conn, broken bool) {
	if broken {
		cn.c.Close()
		return
	}
	select {
	case c.pool <- cn:
	default:
		cn.c.Close()
	}
}

// Do runs one command and returns its reply.
func (c *Client) Do(ctx context.Context, args ...any) (any, error) {
	out, err := c.Pipeline(ctx, [][]any{args})
	if err != nil {
		return nil, err
	}
	if e, ok := out[0].(error); ok {
		return nil, e
	}
	return out[0], nil
}

// Pipeline sends all commands in one round trip. Per-command errors (including
// Nil) are returned in place of that command's reply.
func (c *Client) Pipeline(ctx context.Context, cmds [][]any) ([]any, error) {
	cn, err := c.get(ctx)
	if err != nil {
		return nil, err
	}
	deadline := time.Now().Add(c.timeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	cn.c.SetDeadline(deadline)
	for _, args := range cmds {
		writeCommand(cn.w, args)
	}
	if err := cn.w.Flush(); err != nil {
		c.put(cn, true)
		return nil, err
	}
	out := make([]any, len(cmds))
	for i := range cmds {
		v, err := readReply(cn.r)
		if err != nil {
			var re Error
			if !errors.As(err, &re) && !errors.Is(err, Nil) {
				c.put(cn, true) // protocol or network error: connection is unusable
				return nil, err
			}
			v = err
		}
		out[i] = v
	}
	c.put(cn, false)
	return out, nil
}

func writeCommand(w *bufio.Writer, args []any) {
	fmt.Fprintf(w, "*%d\r\n", len(args))
	for _, a := range args {
		var s string
		switch v := a.(type) {
		case string:
			s = v
		case []byte:
			s = string(v)
		case int:
			s = strconv.Itoa(v)
		case int64:
			s = strconv.FormatInt(v, 10)
		case uint64:
			s = strconv.FormatUint(v, 10)
		default:
			s = fmt.Sprint(v)
		}
		fmt.Fprintf(w, "$%d\r\n%s\r\n", len(s), s)
	}
}

func readLine(r *bufio.Reader) (string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return "", err
	}
	if len(line) < 2 || line[len(line)-2] != '\r' {
		return "", errors.New("redis: malformed line")
	}
	return line[:len(line)-2], nil
}

func readReply(r *bufio.Reader) (any, error) {
	line, err := readLine(r)
	if err != nil {
		return nil, err
	}
	if line == "" {
		return nil, errors.New("redis: empty reply")
	}
	switch line[0] {
	case '+':
		return line[1:], nil
	case '-':
		return nil, Error(line[1:])
	case ':':
		return strconv.ParseInt(line[1:], 10, 64)
	case '$':
		n, err := strconv.Atoi(line[1:])
		if err != nil {
			return nil, err
		}
		if n < 0 {
			return nil, Nil
		}
		buf := make([]byte, n+2)
		if _, err := ioReadFull(r, buf); err != nil {
			return nil, err
		}
		return string(buf[:n]), nil
	case '*':
		n, err := strconv.Atoi(line[1:])
		if err != nil {
			return nil, err
		}
		if n < 0 {
			return nil, Nil
		}
		arr := make([]any, n)
		for i := range arr {
			v, err := readReply(r)
			if err != nil && !errors.Is(err, Nil) {
				var re Error
				if !errors.As(err, &re) {
					return nil, err
				}
			}
			if err != nil {
				v = nil
			}
			arr[i] = v
		}
		return arr, nil
	}
	return nil, fmt.Errorf("redis: unknown reply type %q", line[0])
}

func ioReadFull(r *bufio.Reader, buf []byte) (int, error) {
	n := 0
	for n < len(buf) {
		m, err := r.Read(buf[n:])
		n += m
		if err != nil {
			return n, err
		}
	}
	return n, nil
}

// Close closes idle connections.
func (c *Client) Close() {
	for {
		select {
		case cn := <-c.pool:
			cn.c.Close()
		default:
			return
		}
	}
}
