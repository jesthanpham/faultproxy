package pgwire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"runtime"
	"testing"
	"testing/iotest"
)

// The files in testdata are real traffic: psql and the payments ledger (pgjdbc) talking to Postgres 17.

func recorded(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile("testdata/" + name)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func readAll(t *testing.T, r *Reader) []Message {
	t.Helper()
	var out []Message
	for {
		m, err := r.Next()
		if err == io.EOF {
			return out
		}
		if err != nil {
			t.Fatalf("after %d messages: %v", len(out), err)
		}
		out = append(out, m)
	}
}

func TestReaderKeepsEveryRecordedByte(t *testing.T) {
	for _, name := range []string{"pgjdbc.client", "pgjdbc.server"} {
		raw := recorded(t, name)
		var back []byte
		for _, m := range readAll(t, NewReader(bytes.NewReader(raw))) {
			back = append(back, m.Raw...)
		}
		if !bytes.Equal(back, raw) {
			t.Errorf("%s: bytes changed on the way through", name)
		}
	}
}

func TestReaderHandlesMessagesSplitAcrossReads(t *testing.T) {
	raw := recorded(t, "pgjdbc.server")
	want := readAll(t, NewReader(bytes.NewReader(raw)))
	// One byte per read: every message is split at every possible place.
	got := readAll(t, NewReader(iotest.OneByteReader(bytes.NewReader(raw))))
	if len(got) != len(want) || len(got) != 117 {
		t.Fatalf("got %d messages, want %d (117 were recorded)", len(got), len(want))
	}
	for i := range want {
		if !bytes.Equal(got[i].Raw, want[i].Raw) {
			t.Fatalf("message %d differs", i)
		}
	}
}

func TestReaderHandlesOneMessageInTwoReads(t *testing.T) {
	msg := []byte("C\x00\x00\x00\x0bCOMMIT\x00")
	for cut := 1; cut < len(msg); cut++ {
		r := NewReader(io.MultiReader(bytes.NewReader(msg[:cut]), bytes.NewReader(msg[cut:])))
		m, err := r.Next()
		if err != nil || CommandTag(m) != "COMMIT" {
			t.Fatalf("cut at %d: tag %q, err %v", cut, CommandTag(m), err)
		}
	}
}

func TestReaderReportsAConnectionThatDiesMidMessage(t *testing.T) {
	r := NewReader(bytes.NewReader([]byte("C\x00\x00\x00\x0bCOM")))
	if _, err := r.Next(); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("got %v, want unexpected EOF", err)
	}
}

func TestReaderRefusesAnImpossibleLength(t *testing.T) {
	r := NewReader(bytes.NewReader([]byte("C\x00\x00\x00\x03xxxx")))
	if _, err := r.Next(); err == nil {
		t.Fatal("a length below 4 can't be a Postgres message")
	}
}

func TestStartupReadsPsqlHandshake(t *testing.T) {
	r := NewReader(bytes.NewReader(recorded(t, "psql.client")))
	first, err := r.NextStartup()
	if err != nil || first.Code != SSLRequest {
		t.Fatalf("first packet: %+v, %v; psql asks for TLS first", first, err)
	}
	second, err := r.NextStartup()
	if err != nil || second.Code != 3<<16 {
		t.Fatalf("second packet: %+v, %v; want protocol 3.0", second, err)
	}
	if n := len(readAll(t, r)); n != 11 { // ten queries and a goodbye
		t.Fatalf("%d messages after startup, want 11", n)
	}
}

func TestCommandTagsFromTheServer(t *testing.T) {
	raw := recorded(t, "psql.server")[1:] // skip the single byte N that answers the TLS request
	var tags []string
	for _, m := range readAll(t, NewReader(bytes.NewReader(raw))) {
		if m.Type == 'C' {
			tags = append(tags, CommandTag(m))
		}
	}
	// COMMIT was sent three times. The second followed an error, so Postgres answered ROLLBACK.
	// The third failed on a deferred constraint, so there is no tag at all. Only one really committed.
	want := []string{"CREATE TABLE", "BEGIN", "INSERT 0 1", "COMMIT", "BEGIN", "ROLLBACK", "BEGIN", "INSERT 0 1"}
	if len(tags) != len(want) {
		t.Fatalf("got %q", tags)
	}
	for i := range want {
		if tags[i] != want[i] {
			t.Fatalf("got %q, want %q", tags, want)
		}
	}
}

func commitsSeen(t *testing.T, r *Reader) int {
	var c CommitSpotter
	n := 0
	for _, m := range readAll(t, r) {
		if c.IsCommit(m) {
			n++
		}
	}
	return n
}

func TestSpotsPgjdbcCommitsThatReuseANamedStatement(t *testing.T) {
	raw := recorded(t, "pgjdbc.client")
	if n := bytes.Count(raw, []byte("COMMIT")); n != 1 {
		t.Fatalf("the recording should contain the word COMMIT once, has %d", n)
	}
	if n := commitsSeen(t, NewReader(bytes.NewReader(raw))); n != 3 {
		t.Fatalf("spotted %d commits, 3 were recorded", n)
	}
}

func TestSpotsPsqlCommits(t *testing.T) {
	r := NewReader(bytes.NewReader(recorded(t, "psql.client")))
	r.NextStartup()
	r.NextStartup()
	if n := commitsSeen(t, r); n != 3 {
		t.Fatalf("spotted %d commits, psql sent 3", n)
	}
}

func msg(kind byte, body string) Message {
	n := len(body) + 4
	return Message{Type: kind, Raw: append([]byte{kind, 0, 0, byte(n >> 8), byte(n)}, body...)}
}

func TestOnlyExecuteCounts(t *testing.T) {
	var c CommitSpotter
	if c.IsCommit(msg('P', "s\x00COMMIT\x00\x00\x00")) || c.IsCommit(msg('B', "p\x00s\x00\x00\x00\x00\x00\x00\x00")) {
		t.Fatal("preparing a COMMIT is not committing")
	}
	if !c.IsCommit(msg('E', "p\x00\x00\x00\x00\x00")) {
		t.Fatal("executing it is")
	}
}

func TestReplacedStatementIsNoLongerACommit(t *testing.T) {
	var c CommitSpotter
	bindUnnamed, execUnnamed := msg('B', "\x00\x00\x00\x00\x00\x00\x00\x00"), msg('E', "\x00\x00\x00\x00\x00")
	c.IsCommit(msg('P', "\x00COMMIT\x00\x00\x00"))
	c.IsCommit(bindUnnamed)
	c.IsCommit(msg('P', "\x00SELECT 1\x00\x00\x00"))
	c.IsCommit(bindUnnamed)
	if c.IsCommit(execUnnamed) {
		t.Fatal("the unnamed statement was replaced by SELECT 1")
	}
}

func TestCommitSpellings(t *testing.T) {
	for sql, want := range map[string]bool{
		"COMMIT": true, "commit;": true, " Commit ; ": true, "END": true, "COMMIT WORK": true, "commit transaction": true,
		"/* c */ COMMIT": true, "-- c\nCOMMIT": true, "/* a /* nested */ b */ COMMIT": true, "COMMIT -- c": true, "-- c\rCOMMIT": true, "COMMIT;\f": true, "COMMIT /* c */;": true,
		"COMMIT AND CHAIN": true, "COMMIT AND NO CHAIN": true, "commit work and  chain;": true, "END TRANSACTION AND NO CHAIN": true,
		"-- COMMIT": false, "/* COMMIT */": false, "/* COMMIT": false, "/* c */ SELECT 1": false, "SELECT '/*' COMMIT": false,
		"/* c */ COMMIT PREPARED 'x'": false, "COMMIT AND": false, "INSERT INTO t VALUES (1); COMMIT": false,
		"COMMIT PREPARED 'x'": false, "SELECT 'COMMIT'": false, "": false, "ROLLBACK": false,
	} {
		var c CommitSpotter
		if got := c.IsCommit(msg('Q', sql+"\x00")); got != want {
			t.Errorf("%q: got %v", sql, got)
		}
	}
}

func TestCountsWorkInsideTransactions(t *testing.T) {
	// Counted by hand from the recording: 6, 2 and 11 statements in three transactions.
	// Not counted: BEGIN, COMMIT, and the SET that pgjdbc sends between two transactions.
	var s StatementSpotter
	n := 0
	for _, m := range readAll(t, NewReader(bytes.NewReader(recorded(t, "pgjdbc.server")))) {
		if s.IsStatement(m) {
			n++
		}
	}
	if n != 19 {
		t.Errorf("counted %d statements, want 19", n)
	}
}

func TestStatementsOutsideATransaction(t *testing.T) {
	var s StatementSpotter
	for tag, want := range map[string]bool{"SHOW": false, "SET": false, "SELECT 1": false, "INSERT 0 1": true, "UPDATE 1": true, "DELETE 0": true} {
		if got := s.IsStatement(msg('C', tag+"\x00")); got != want {
			t.Errorf("%s alone: got %v, want %v", tag, got, want)
		}
	}
}

func TestAFalseLengthDoesNotCostMemory(t *testing.T) {
	claim := []byte{'D', 0x3f, 0xff, 0xff, 0xff} // says a gigabyte follows, then nothing does
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err := NewReader(bytes.NewReader(claim)).Next()
	runtime.ReadMemStats(&after)
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("got %v", err)
	}
	if used := after.TotalAlloc - before.TotalAlloc; used > 1<<20 {
		t.Errorf("five bytes made the reader allocate %d bytes", used)
	}
}

func TestLargeMessagesArriveUnchanged(t *testing.T) {
	for _, size := range []int{firstChunk - 1, firstChunk, firstChunk + 1, 5_000_000} {
		raw := make([]byte, 5+size)
		for i := range raw {
			raw[i] = byte(i * 7)
		}
		raw[0] = 'D'
		binary.BigEndian.PutUint32(raw[1:], uint32(size+4))
		r := NewReader(io.MultiReader(bytes.NewReader(raw), bytes.NewReader([]byte("Z\x00\x00\x00\x05I"))))
		m, err := r.Next()
		if err != nil || !bytes.Equal(m.Raw, raw) {
			t.Fatalf("%d bytes: changed on the way, or %v", size, err)
		}
		if next, err := r.Next(); err != nil || next.Type != 'Z' {
			t.Fatalf("%d bytes: the message after it is %q, %v", size, next.Type, err)
		}
	}
}
