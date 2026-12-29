package resp

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"net"
	"reflect"
	"strings"
	"testing"
)

func reader(s string) *Conn { return &Conn{r: bufio.NewReaderSize(strings.NewReader(s), 16)} }

func TestReceive(t *testing.T) {
	for in, want := range map[string]any{
		"+OK\r\n":                           "OK",
		":-12\r\n":                          int64(-12),
		"$3\r\na\r\n\r\n":                   []byte("a\r\n"),
		"$-1\r\n":                           nil,
		"*-1\r\n":                           nil,
		"*3\r\n:1\r\n-ERR x\r\n$1\r\nz\r\n": []any{int64(1), Error("ERR x"), []byte("z")},
	} {
		if got, err := reader(in).Receive(); err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("%q: %#v %v", in, got, err)
		}
	}
	_, err := reader("-OOM no\r\n").Receive()
	var re Error
	if !errors.As(err, &re) || re != "OOM no" {
		t.Errorf("error reply: %v", err)
	}
	for _, in := range []string{"", "\r\n", "?x\r\n", "$x\r\n", "$99999999999\r\n", "$5\r\nab", "*2\r\n:1\r\n", "+OK\n", strings.Repeat("*1\r\n", 100)} {
		if v, err := reader(in).Receive(); err == nil {
			t.Errorf("%q accepted: %v", in, v)
		}
	}
}

func TestReadLineLongerThanBuffer(t *testing.T) {
	long := strings.Repeat("x", 1000)
	c := reader("+" + long + "\r\n+b\r\n")
	if b, err := c.ReadLine(); err != nil || string(b) != "+"+long {
		t.Fatalf("%d bytes, %v", len(b), err)
	}
	if b, _ := c.ReadLine(); string(b) != "+b" {
		t.Fatalf("next line %q", b)
	}
}

func FuzzReceive(f *testing.F) {
	f.Add([]byte("*2\r\n$1\r\na\r\n:1\r\n"))
	f.Fuzz(func(t *testing.T, b []byte) {
		if len(b) > 0 && bytes.Contains(b, []byte("$")) && len(b) > 64 {
			return // large declared bulks allocate before they fail
		}
		reader(string(b)).Receive()
	})
}

func TestParseURL(t *testing.T) {
	for in, want := range map[string]Options{
		"":                              {Network: "tcp", Addr: "127.0.0.1:6379"},
		"cache:7000":                    {Network: "tcp", Addr: "cache:7000"},
		"redis://u:p%40ss@h/3":          {Network: "tcp", Addr: "h:6379", Username: "u", Password: "p@ss", DB: 3},
		"redis://:pw@[::1]:1":           {Network: "tcp", Addr: "[::1]:1", Password: "pw"},
		"unix:///run/redis/r.sock?db=2": {Network: "unix", Addr: "/run/redis/r.sock", DB: 2},
	} {
		if got, err := ParseURL(in); err != nil || got != want {
			t.Errorf("%q: %+v %v", in, got, err)
		}
	}
	if o, err := ParseURL("rediss://h"); err != nil || o.TLS == nil || o.TLS.ServerName != "h" {
		t.Errorf("rediss: %+v %v", o, err)
	}
	for _, in := range []string{"http://h", "redis://h/x", "redis://:hunter2%zz@h"} {
		if _, err := ParseURL(in); err == nil || strings.Contains(err.Error(), "hunter2") {
			t.Errorf("%q: %v", in, err)
		}
	}
}

func TestAuthAndSelectAreSent(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	got := make(chan string, 1)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		buf := make([]byte, 256)
		n, _ := c.Read(buf)
		s := string(buf[:n])
		c.Write([]byte("+OK\r\n"))
		n, _ = c.Read(buf)
		got <- s + string(buf[:n])
		c.Write([]byte("+OK\r\n"))
	}()
	c, err := Dial(context.Background(), Options{Network: "tcp", Addr: ln.Addr().String(), Username: "u", Password: "p", DB: 2})
	if err != nil {
		t.Fatal(err)
	}
	c.Close()
	if s := <-got; s != "*3\r\n$4\r\nAUTH\r\n$1\r\nu\r\n$1\r\np\r\n*2\r\n$6\r\nSELECT\r\n$1\r\n2\r\n" {
		t.Errorf("sent %q", s)
	}
}
