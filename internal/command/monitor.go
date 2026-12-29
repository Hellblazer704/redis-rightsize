// Package command understands Redis commands: it parses MONITOR output and
// maps commands to the keyspace operations they perform.
package command

import (
	"bytes"
	"errors"
)

// Line is one parsed MONITOR line. Args alias the parser's buffer and are only
// valid until the next call to Parse.
type Line struct {
	Time   int64 // microseconds since the epoch
	DB     int
	Client []byte
	Args   [][]byte
}

// Parser parses MONITOR lines, reusing its buffers.
type Parser struct {
	buf  []byte
	ends []int
	args [][]byte
}

var errMalformed = errors.New("malformed MONITOR line")

// Parse parses a line such as
//
//	1339518083.107412 [0 127.0.0.1:60866] "set" "k" "a\x00b"
//
// Arguments use the escapes of sdscatrepr: \\ \" \n \r \t \a \b and \xHH.
func (p *Parser) Parse(b []byte, l *Line) error {
	b = bytes.TrimPrefix(b, []byte("+"))
	sec, b, ok := digits(b)
	if !ok || len(b) < 8 || b[0] != '.' {
		return errMalformed
	}
	usec, rest, ok := digits(b[1:])
	if !ok || len(b)-1-len(rest) != 6 || sec > 1<<42 {
		return errMalformed
	}
	l.Time = sec*1_000_000 + usec
	b = rest
	if len(b) < 2 || b[0] != ' ' || b[1] != '[' {
		return errMalformed
	}
	db, b, ok := digits(b[2:])
	if !ok || db > 1<<30 || len(b) == 0 || b[0] != ' ' {
		return errMalformed
	}
	l.DB = int(db)
	// A unix socket path may itself contain ']', so look for the bracket that
	// precedes the first argument.
	end := bytes.Index(b, []byte("] \""))
	if end < 1 {
		return errMalformed
	}
	l.Client = b[1:end]
	return p.parseArgs(b[end+2:], l)
}

func (p *Parser) parseArgs(b []byte, l *Line) error {
	p.buf, p.ends, p.args = p.buf[:0], p.ends[:0], p.args[:0]
	for {
		if len(b) == 0 || b[0] != '"' {
			return errMalformed
		}
		b = b[1:]
		for {
			i := bytes.IndexAny(b, `"\`)
			if i < 0 {
				return errMalformed
			}
			p.buf = append(p.buf, b[:i]...)
			if b[i] == '"' {
				b = b[i+1:]
				break
			}
			if len(b) < i+2 {
				return errMalformed
			}
			c := b[i+1]
			b = b[i+2:]
			switch c {
			case '\\', '"':
			case 'n':
				c = '\n'
			case 'r':
				c = '\r'
			case 't':
				c = '\t'
			case 'a':
				c = '\a'
			case 'b':
				c = '\b'
			case 'x':
				if len(b) < 2 {
					return errMalformed
				}
				hi, lo := unhex(b[0]), unhex(b[1])
				if hi < 0 || lo < 0 {
					return errMalformed
				}
				c = byte(hi<<4 | lo)
				b = b[2:]
			default:
				return errMalformed
			}
			p.buf = append(p.buf, c)
		}
		p.ends = append(p.ends, len(p.buf))
		if len(b) == 0 {
			break
		}
		if b[0] != ' ' {
			return errMalformed
		}
		b = b[1:]
	}
	start := 0
	for _, e := range p.ends {
		p.args = append(p.args, p.buf[start:e:e])
		start = e
	}
	l.Args = p.args
	return nil
}

func digits(b []byte) (int64, []byte, bool) {
	var n int64
	i := 0
	for ; i < len(b) && b[i] >= '0' && b[i] <= '9'; i++ {
		if i == 18 {
			return 0, b, false
		}
		n = n*10 + int64(b[i]-'0')
	}
	return n, b[i:], i > 0
}

func unhex(c byte) int {
	switch {
	case c >= '0' && c <= '9':
		return int(c - '0')
	case c >= 'a' && c <= 'f':
		return int(c-'a') + 10
	case c >= 'A' && c <= 'F':
		return int(c-'A') + 10
	}
	return -1
}
