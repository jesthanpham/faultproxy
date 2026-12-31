// Package pgwire reads the Postgres wire protocol just enough to know what each message is.
//
// After login, every message in both directions looks the same: one byte for the type, four bytes for the
// length (which counts itself but not the type byte), then the content. The first packets a client sends have no type byte.
// Docs: https://www.postgresql.org/docs/17/protocol-message-formats.html
package pgwire

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
)

// Codes a client can put in its first packet instead of a protocol version.
const (
	CancelRequest = 80877102
	SSLRequest    = 80877103
	GSSENCRequest = 80877104
)

const (
	maxMessage = 1 << 30  // Postgres itself refuses anything near 1 GB
	firstChunk = 64 << 10 // memory given to a message before its bytes arrive
	maxStartup = 10000    // the limit Postgres uses for a first packet
)

// ErrMalformed means the bytes can't be a Postgres message.
var ErrMalformed = errors.New("malformed message")

// Message is one complete message. Raw is every byte of it, so it can be forwarded unchanged.
type Message struct {
	Type byte
	Raw  []byte
}

// Body is the content after the type and length.
func (m Message) Body() []byte { return m.Raw[5:] }

// Startup is one of a client's first packets.
type Startup struct {
	Code uint32
	Raw  []byte
}

// Reader cuts a stream of bytes into messages. TCP delivers bytes, not messages: one read can hold half a
// message or five of them. io.ReadFull keeps reading until the whole message is there.
type Reader struct{ r *bufio.Reader }

func NewReader(r io.Reader) *Reader { return &Reader{bufio.NewReader(r)} }

// Buffered says how many bytes have already arrived but were not returned yet.
func (r *Reader) Buffered() int { return r.r.Buffered() }

// Next returns the next message. io.EOF means the stream ended cleanly between two messages.
func (r *Reader) Next() (Message, error) {
	var head [5]byte
	if _, err := io.ReadFull(r.r, head[:]); err != nil {
		return Message{}, err
	}
	n := binary.BigEndian.Uint32(head[1:])
	if n < 4 || n > maxMessage {
		return Message{}, fmt.Errorf("%w: type %q, length %d", ErrMalformed, head[0], n)
	}
	// The length is only a claim until the bytes arrive, so the buffer grows with them instead of all at once.
	size := 1 + int(n)
	raw := make([]byte, 5, min(size, firstChunk))
	copy(raw, head[:])
	for have := len(raw); have < size; have = len(raw) {
		step := min(size-have, firstChunk)
		raw = slices.Grow(raw, step)[:have+step]
		if err := r.rest(raw[have:]); err != nil {
			return Message{}, err
		}
	}
	return Message{Type: head[0], Raw: raw}, nil
}

// NextStartup returns the next untyped packet from the start of a connection.
func (r *Reader) NextStartup() (Startup, error) {
	var head [8]byte
	if _, err := io.ReadFull(r.r, head[:]); err != nil {
		return Startup{}, err
	}
	n := binary.BigEndian.Uint32(head[:])
	if n < 8 || n > maxStartup {
		return Startup{}, fmt.Errorf("first packet has impossible length %d", n)
	}
	raw := make([]byte, n)
	copy(raw, head[:])
	if err := r.rest(raw[8:]); err != nil {
		return Startup{}, err
	}
	return Startup{Code: binary.BigEndian.Uint32(head[4:]), Raw: raw}, nil
}

func (r *Reader) rest(buf []byte) error {
	_, err := io.ReadFull(r.r, buf)
	if err == io.EOF { // the header arrived, so ending here is not a clean end
		return io.ErrUnexpectedEOF
	}
	return err
}

// CommandTag returns the text of a server CommandComplete message, such as "COMMIT" or "INSERT 0 1".
func CommandTag(m Message) string {
	tag, _ := cutString(m.Body())
	return tag
}

// CommitSpotter watches what one client sends and says when a message would make Postgres run a COMMIT.
//
// In simple mode the text is right there in the Query message. In extended mode the text is only in Parse, which
// gives it a name. Bind points a portal (a statement ready to run) at that name, and Execute runs the portal.
// pgjdbc sends Parse once and then only Bind and Execute, so the names have to be remembered.
// A COMMIT hidden inside a longer string of statements is not spotted.
type CommitSpotter struct {
	statements map[string]bool // statement name -> is it a COMMIT
	portals    map[string]bool // portal name -> is it a COMMIT
}

func (c *CommitSpotter) IsCommit(m Message) bool {
	if c.statements == nil {
		c.statements, c.portals = map[string]bool{}, map[string]bool{}
	}
	switch m.Type {
	case 'Q':
		sql, _ := cutString(m.Body())
		return isCommitSQL(sql)
	case 'P':
		name, rest := cutString(m.Body())
		sql, _ := cutString(rest)
		c.statements[name] = isCommitSQL(sql)
	case 'B':
		portal, rest := cutString(m.Body())
		statement, _ := cutString(rest)
		c.portals[portal] = c.statements[statement]
	case 'E':
		portal, _ := cutString(m.Body())
		return c.portals[portal]
	}
	return false
}

// StatementSpotter watches what the server sends on one connection and says when a statement that counts as work
// has finished. Work means anything inside a transaction, except the commands that open and close it.
// A write outside BEGIN and COMMIT counts too: Postgres treats it as a transaction of its own.
type StatementSpotter struct{ inTransaction bool }

func (s *StatementSpotter) IsStatement(m Message) bool {
	switch m.Type {
	case 'Z': // the status byte: I means idle, T in a transaction, E in a failed one
		s.inTransaction = len(m.Body()) > 0 && m.Body()[0] != 'I'
	case 'C':
		word, _, _ := strings.Cut(CommandTag(m), " ")
		switch word {
		case "BEGIN", "START":
			s.inTransaction = true
			return false
		case "COMMIT", "ROLLBACK":
			s.inTransaction = false
			return false
		case "INSERT", "UPDATE", "DELETE", "MERGE":
			return true
		}
		return s.inTransaction
	}
	return false
}

// isCommitSQL compares the whole text, without comments, with the few ways to write a COMMIT. It isn't an SQL parser.
func isCommitSQL(sql string) bool {
	words := strings.Join(strings.Fields(strings.ToUpper(withoutComments(sql))), " ")
	words = strings.Trim(words, "; ")
	words = strings.TrimSuffix(words, " AND CHAIN")
	words = strings.TrimSuffix(words, " AND NO CHAIN")
	switch words {
	case "COMMIT", "COMMIT WORK", "COMMIT TRANSACTION", "END", "END WORK", "END TRANSACTION":
		return true
	}
	return false
}

// withoutComments replaces each comment with a space. It doesn't know about quotes, so it can damage a text like
// '--'. That's fine here: the quote itself stays, and a COMMIT has no quotes.
func withoutComments(sql string) string {
	var out strings.Builder
	for sql != "" {
		switch {
		case strings.HasPrefix(sql, "--"):
			end := strings.IndexAny(sql, "\r\n")
			if end < 0 {
				end = len(sql)
			}
			sql = sql[end:]
			out.WriteByte(' ')
		case strings.HasPrefix(sql, "/*"):
			sql = afterBlockComment(sql)
			out.WriteByte(' ')
		default:
			out.WriteByte(sql[0])
			sql = sql[1:]
		}
	}
	return out.String()
}

// afterBlockComment returns what follows a block comment. In Postgres these can sit inside each other.
func afterBlockComment(sql string) string {
	depth := 0
	for i := 0; i+1 < len(sql); i++ {
		switch sql[i : i+2] {
		case "/*":
			depth++
			i++
		case "*/":
			depth--
			i++
			if depth == 0 {
				return sql[i+1:]
			}
		}
	}
	return ""
}

// cutString splits off a zero-terminated string.
func cutString(b []byte) (string, []byte) {
	s, rest, _ := bytes.Cut(b, []byte{0})
	return string(s), rest
}
