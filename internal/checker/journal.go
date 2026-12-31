package checker

import (
	"encoding/json"
	"errors"
	"io"
	"os"
	"sync"
)

// Attempt is one try at one transfer.
type Attempt struct {
	Transfer
	Try    int    `json:"try"`
	Answer Answer `json:"answer,omitempty"`
	Detail string `json:"detail,omitempty"`
}

// Journal is everything the client tried, in the order it started.
type Journal struct{ Attempts []Attempt }

// Writer appends to a journal file, one JSON line per event. The line saying "trying" is written before the
// request goes out, so a client that dies halfway still leaves a trace.
type Writer struct {
	mu   sync.Mutex
	file *os.File
	err  error
}

func Create(path string) (*Writer, error) {
	f, err := os.Create(path)
	return &Writer{file: f}, err
}

func (w *Writer) Try(t Transfer, try int) { w.write(Attempt{Transfer: t, Try: try}) }

func (w *Writer) Answer(t Transfer, try int, a Answer, detail string) {
	w.write(Attempt{Transfer: t, Try: try, Answer: a, Detail: detail})
}

func (w *Writer) write(a Attempt) {
	line, err := json.Marshal(a)
	w.mu.Lock()
	defer w.mu.Unlock()
	if err == nil {
		_, err = w.file.Write(append(line, '\n'))
	}
	w.err = errors.Join(w.err, err)
}

// Close reports any write that failed. A journal with holes can't be checked.
func (w *Writer) Close() error { return errors.Join(w.err, w.file.Close()) }

// Load reads a journal back. A try without an answer line counts as no answer.
func Load(path string) (Journal, error) {
	f, err := os.Open(path)
	if err != nil {
		return Journal{}, err
	}
	defer f.Close()
	type id struct {
		ref string
		try int
	}
	var j Journal
	at := map[id]int{}
	for dec := json.NewDecoder(f); ; {
		var a Attempt
		if err := dec.Decode(&a); err == io.EOF {
			return j, nil
		} else if err != nil {
			return Journal{}, err
		}
		key := id{a.Ref, a.Try}
		if i, ok := at[key]; ok {
			j.Attempts[i].Answer, j.Attempts[i].Detail = a.Answer, a.Detail
			continue
		}
		a.Answer = NoAnswer
		at[key] = len(j.Attempts)
		j.Attempts = append(j.Attempts, a)
	}
}

// Unconfirmed lists the transfers that never got a clear yes, in the order they were tried.
func (j Journal) Unconfirmed() []string {
	_, answers, order := j.byTransfer()
	var refs []string
	for _, ref := range order {
		if answers[ref] != Succeeded {
			refs = append(refs, ref)
		}
	}
	return refs
}

// byTransfer sums up all tries of each transfer. One clear yes is a yes. It is a no only if every try was refused:
// after one unclear try, a later refusal doesn't prove the first one did nothing.
func (j Journal) byTransfer() (map[string]Transfer, map[string]Answer, []string) {
	transfers, answers := map[string]Transfer{}, map[string]Answer{}
	var order []string
	for _, a := range j.Attempts {
		before, seen := answers[a.Ref]
		if !seen {
			transfers[a.Ref] = a.Transfer
			answers[a.Ref] = a.Answer
			order = append(order, a.Ref)
			continue
		}
		if a.Answer == Succeeded || before == Rejected && a.Answer == NoAnswer {
			answers[a.Ref] = a.Answer
		}
	}
	return transfers, answers, order
}
