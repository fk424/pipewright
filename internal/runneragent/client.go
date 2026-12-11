package runneragent

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"sync"
)

// Client is the controller-side half of the stdio Agent protocol. The caller
// supplies an SSH session's ReadWriteCloser, so transport setup remains in the
// target package while task framing stays transport-independent.
type Client struct {
	session io.ReadWriteCloser
	read    *bufio.Scanner
	writeMu sync.Mutex
}

func NewClient(session io.ReadWriteCloser) *Client {
	s := bufio.NewScanner(session)
	s.Buffer(make([]byte, 4096), 1<<20)
	return &Client{session: session, read: s}
}

func (c *Client) ReadFrame() (Frame, error) {
	if !c.read.Scan() {
		if err := c.read.Err(); err != nil {
			return Frame{}, err
		}
		return Frame{}, io.EOF
	}
	var f Frame
	if err := json.Unmarshal(c.read.Bytes(), &f); err != nil {
		return Frame{}, fmt.Errorf("runner agent frame: %w", err)
	}
	return f, nil
}

func (c *Client) Send(ctx context.Context, f Frame) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}
	b, err := json.Marshal(f)
	if err != nil {
		return err
	}
	b = append(b, '\n')
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	_, err = c.session.Write(b)
	return err
}

func (c *Client) Close() error { return c.session.Close() }
