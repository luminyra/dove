// Package smtptest runs a minimal SMTP server that keeps what it receives,
// for tests.
package smtptest

import (
	"bufio"
	"io"
	"mime"
	"mime/quotedprintable"
	"net"
	"net/mail"
	"strings"
	"sync"
	"testing"
)

// Message is a received email.
type Message struct {
	From    string
	To      []string
	Subject string
	// Text is the decoded body.
	Text string
}

// Server speaks just enough SMTP for net/smtp, without TLS or
// authentication.
type Server struct {
	// Addr is host:port.
	Addr string
	// Reject makes RCPT TO fail with 550 for these addresses.
	Reject map[string]bool

	mu       sync.Mutex
	messages []Message
	arrived  chan struct{}
}

// Start serves until the test ends.
func Start(t testing.TB) *Server {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{Addr: l.Addr().String(), Reject: map[string]bool{}, arrived: make(chan struct{}, 100)}
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go s.serve(conn)
		}
	}()
	return s
}

// Messages returns what has arrived so far.
func (s *Server) Messages() []Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Message(nil), s.messages...)
}

// Arrived signals each delivered message.
func (s *Server) Arrived() <-chan struct{} { return s.arrived }

func (s *Server) serve(conn net.Conn) {
	defer conn.Close()
	r := bufio.NewReader(conn)
	reply := func(line string) { io.WriteString(conn, line+"\r\n") }
	reply("220 smtptest ready")
	var from string
	var to []string
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return
		}
		cmd := strings.ToUpper(strings.TrimSpace(line))
		switch {
		case strings.HasPrefix(cmd, "EHLO"), strings.HasPrefix(cmd, "HELO"):
			reply("250 smtptest")
		case strings.HasPrefix(cmd, "MAIL FROM:"):
			from, to = address(line), nil
			reply("250 ok")
		case strings.HasPrefix(cmd, "RCPT TO:"):
			if rcpt := address(line); s.Reject[rcpt] {
				reply("550 no such mailbox")
			} else {
				to = append(to, rcpt)
				reply("250 ok")
			}
		case cmd == "DATA":
			reply("354 go ahead")
			var data strings.Builder
			for {
				l, err := r.ReadString('\n')
				if err != nil {
					return
				}
				if l == ".\r\n" {
					break
				}
				data.WriteString(strings.TrimPrefix(l, "."))
			}
			s.keep(from, to, data.String())
			reply("250 queued")
		case cmd == "QUIT":
			reply("221 bye")
			return
		default:
			reply("250 ok")
		}
	}
}

func address(line string) string {
	_, rest, _ := strings.Cut(line, ":")
	return strings.Trim(strings.TrimSpace(rest), "<>")
}

func (s *Server) keep(from string, to []string, data string) {
	m := Message{From: from, To: to}
	if msg, err := mail.ReadMessage(strings.NewReader(data)); err == nil {
		m.Subject, _ = new(mime.WordDecoder).DecodeHeader(msg.Header.Get("Subject"))
		body, _ := io.ReadAll(quotedprintable.NewReader(msg.Body))
		m.Text = strings.ReplaceAll(string(body), "\r\n", "\n")
	}
	s.mu.Lock()
	s.messages = append(s.messages, m)
	s.mu.Unlock()
	s.arrived <- struct{}{}
}
