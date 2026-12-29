// Package resp is a small Redis client: enough of RESP2 to send commands,
// pipeline them, and read replies.
package resp

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// Error is an error reply from the server.
type Error string

func (e Error) Error() string { return string(e) }

// maxBulk guards against allocating on a corrupt length.
const maxBulk = 512 << 20

// Conn is a connection to a server. It is not safe for concurrent use.
type Conn struct {
	c   net.Conn
	r   *bufio.Reader
	w   *bufio.Writer
	num [20]byte
}

// Options locate and authenticate against a server.
type Options struct {
	Network, Addr      string
	Username, Password string
	DB                 int
	TLS                *tls.Config
}

// ParseURL parses redis://, rediss:// and unix:// URLs, or a bare host:port.
// Errors never repeat the input, which may contain a password.
func ParseURL(s string) (Options, error) {
	if !strings.Contains(s, "://") {
		s = "redis://" + s
	}
	u, err := url.Parse(s)
	if err != nil {
		return Options{}, errors.New("invalid Redis URL (percent-encode special characters in the password)")
	}
	o := Options{Network: "tcp", Username: u.User.Username()}
	o.Password, _ = u.User.Password()
	path := strings.Trim(u.Path, "/")
	switch u.Scheme {
	case "unix":
		o.Network, o.Addr = "unix", u.Path
		path = u.Query().Get("db")
	case "rediss":
		o.TLS = &tls.Config{ServerName: u.Hostname(), MinVersion: tls.VersionTLS12}
		fallthrough
	case "redis":
		host, port := u.Hostname(), u.Port()
		if host == "" {
			host = "127.0.0.1"
		}
		if port == "" {
			port = "6379"
		}
		o.Addr = net.JoinHostPort(host, port)
	default:
		return Options{}, fmt.Errorf("unsupported URL scheme %q (want redis, rediss or unix)", u.Scheme)
	}
	if path != "" {
		if o.DB, err = strconv.Atoi(path); err != nil || o.DB < 0 {
			return Options{}, errors.New("invalid database number in Redis URL")
		}
	}
	return o, nil
}

// Dial connects, authenticates and selects the database.
func Dial(ctx context.Context, o Options) (*Conn, error) {
	d := net.Dialer{Timeout: 10 * time.Second}
	nc, err := d.DialContext(ctx, o.Network, o.Addr)
	if err != nil {
		return nil, err
	}
	if o.TLS != nil {
		tc := tls.Client(nc, o.TLS)
		if err := tc.HandshakeContext(ctx); err != nil {
			nc.Close()
			return nil, err
		}
		nc = tc
	}
	c := &Conn{c: nc, r: bufio.NewReaderSize(nc, 1<<16), w: bufio.NewWriterSize(nc, 1<<16)}
	if o.Password != "" {
		args := []string{"AUTH", o.Password}
		if o.Username != "" {
			args = []string{"AUTH", o.Username, o.Password}
		}
		if _, err := c.Do(args...); err != nil {
			nc.Close()
			return nil, fmt.Errorf("authentication failed: %w", err)
		}
	}
	if o.DB != 0 {
		if _, err := c.Do("SELECT", strconv.Itoa(o.DB)); err != nil {
			nc.Close()
			return nil, err
		}
	}
	return c, nil
}

// Close closes the connection.
func (c *Conn) Close() error { return c.c.Close() }

// SetReadDeadline bounds the next read.
func (c *Conn) SetReadDeadline(t time.Time) error { return c.c.SetReadDeadline(t) }

// Send buffers a command of string arguments.
func (c *Conn) Send(args ...string) {
	c.Begin(len(args))
	for _, a := range args {
		c.length('$', len(a))
		c.w.WriteString(a)
		c.w.WriteString("\r\n")
	}
}

// Begin starts a command of n arguments, each then added with Arg.
func (c *Conn) Begin(n int) { c.length('*', n) }

// Arg adds one argument. bufio keeps any write error for Flush to return.
func (c *Conn) Arg(b []byte) {
	c.length('$', len(b))
	c.w.Write(b)
	c.w.WriteString("\r\n")
}

func (c *Conn) length(prefix byte, n int) {
	c.w.WriteByte(prefix)
	c.w.Write(strconv.AppendInt(c.num[:0], int64(n), 10))
	c.w.WriteString("\r\n")
}

// Flush writes buffered commands.
func (c *Conn) Flush() error { return c.w.Flush() }

// Do sends one command and reads its reply.
func (c *Conn) Do(args ...string) (any, error) {
	c.Send(args...)
	if err := c.Flush(); err != nil {
		return nil, err
	}
	return c.Receive()
}

// Text is Do for commands that reply with a string.
func (c *Conn) Text(args ...string) (string, error) {
	v, err := c.Do(args...)
	if err != nil {
		return "", err
	}
	switch v := v.(type) {
	case []byte:
		return string(v), nil
	case string:
		return v, nil
	}
	return "", fmt.Errorf("%s: unexpected reply type %T", args[0], v)
}

// ReadLine returns one raw line without its terminator, for MONITOR. The slice
// is valid until the next read unless the line exceeded the buffer.
func (c *Conn) ReadLine() ([]byte, error) {
	b, err := c.r.ReadSlice('\n')
	if errors.Is(err, bufio.ErrBufferFull) {
		long := append([]byte(nil), b...)
		for errors.Is(err, bufio.ErrBufferFull) {
			if len(long) > maxBulk {
				return nil, errors.New("reply line too long")
			}
			b, err = c.r.ReadSlice('\n')
			long = append(long, b...)
		}
		b = long
	}
	if err != nil {
		return nil, err
	}
	if len(b) < 2 || b[len(b)-2] != '\r' {
		return nil, errors.New("reply line is not terminated by CRLF")
	}
	return b[:len(b)-2], nil
}

// Receive reads one reply: string, []byte, int64, []any or nil. An error reply
// is returned as Error.
func (c *Conn) Receive() (any, error) { return c.receive(0) }

func (c *Conn) receive(depth int) (any, error) {
	line, err := c.ReadLine()
	if err != nil {
		return nil, err
	}
	if len(line) == 0 {
		return nil, errors.New("empty reply")
	}
	body := line[1:]
	switch line[0] {
	case '+':
		return string(body), nil
	case '-':
		return nil, Error(body)
	case ':':
		return strconv.ParseInt(string(body), 10, 64)
	case '$':
		n, err := strconv.Atoi(string(body))
		if err != nil || n < -1 || n > maxBulk {
			return nil, errors.New("bad bulk length")
		}
		if n < 0 {
			return nil, nil
		}
		b := make([]byte, n+2)
		if _, err := io.ReadFull(c.r, b); err != nil {
			return nil, err
		}
		return b[:n], nil
	case '*':
		n, err := strconv.Atoi(string(body))
		if err != nil || n < -1 || n > 1<<20 || depth > 8 {
			return nil, errors.New("bad array length")
		}
		if n < 0 {
			return nil, nil
		}
		out := make([]any, 0, min(n, 1024))
		for range n {
			v, err := c.receive(depth + 1)
			var re Error
			if errors.As(err, &re) {
				v = re
			} else if err != nil {
				return nil, err
			}
			out = append(out, v)
		}
		return out, nil
	}
	return nil, fmt.Errorf("unknown reply type %q", line[0])
}

// Info runs INFO for the given sections and returns its fields.
func (c *Conn) Info(sections ...string) (map[string]string, error) {
	out := map[string]string{}
	if len(sections) == 0 {
		sections = []string{"default"}
	}
	for _, s := range sections {
		text, err := c.Text("INFO", s)
		if err != nil {
			return nil, err
		}
		for _, line := range strings.Split(text, "\n") {
			if k, v, ok := strings.Cut(strings.TrimRight(line, "\r"), ":"); ok {
				out[k] = v
			}
		}
	}
	return out, nil
}
