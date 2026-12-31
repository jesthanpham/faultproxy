package harness

import (
	"testing"

	"github.com/jesthanpham/faultproxy/internal/checker"
	"github.com/jesthanpham/faultproxy/internal/fault"
)

func try(ref string, n int, from string, amount int64, a checker.Answer, detail string) checker.Attempt {
	return checker.Attempt{Transfer: checker.Transfer{Ref: ref, From: from, To: "x", Amount: amount}, Try: n, Answer: a, Detail: detail}
}

// firstHit and secondHit have the same totals: two transfers, one retry. Only which transfer was hit differs.
func firstHit(account, detail string) checker.Journal {
	return checker.Journal{Attempts: []checker.Attempt{
		try("t01", 1, account, 5, checker.NoAnswer, detail), try("t01", 2, account, 5, checker.Succeeded, ""), try("t02", 1, account, 6, checker.Succeeded, ""),
	}}
}

func secondHit() checker.Journal {
	return checker.Journal{Attempts: []checker.Attempt{
		try("t01", 1, "a", 5, checker.Succeeded, ""), try("t02", 1, "a", 6, checker.NoAnswer, ""), try("t02", 2, "a", 6, checker.Succeeded, ""),
	}}
}

func result(clients int, j checker.Journal) Result {
	return Result{Plan: fault.Plan{Clients: clients}, Report: checker.Check(j, checker.Snapshot{}), Journal: j}
}

func TestSameNoticesWhichTransferWasHit(t *testing.T) {
	a, b := result(1, firstHit("a", "")), result(1, secondHit())
	b.Report = a.Report
	if Same(a, b) {
		t.Error("the fault hit another transfer, that is not the same run")
	}
}

func TestSameNoticesAnotherAmount(t *testing.T) {
	other := firstHit("a", "")
	other.Attempts[2].Amount = 7
	a, b := result(1, firstHit("a", "")), result(1, other)
	b.Report = a.Report
	if Same(a, b) {
		t.Error("a different amount is a different run")
	}
}

func TestSameIgnoresErrorTextAndAccountIDs(t *testing.T) {
	if !Same(result(1, firstHit("a", "EOF")), result(1, firstHit("b", "connection reset"))) {
		t.Error("error text and account IDs may differ between two runs of one plan")
	}
}

func TestSameIgnoresOrderWithSeveralClients(t *testing.T) {
	a, b := result(4, firstHit("a", "")), result(4, secondHit())
	b.Report = a.Report
	if !Same(a, b) {
		t.Error("with several clients, which transfer is hit may shift")
	}
}

func TestSavedResultComesBackWithItsJournal(t *testing.T) {
	dir := t.TempDir()
	r := Result{Plan: fault.Plan{Clients: 1, Target: "broken"}, Fired: []fault.Fired{}}
	w, err := prepare(dir, r.Plan)
	if err != nil {
		t.Fatal(err)
	}
	w.Try(checker.Transfer{Ref: "t01", Amount: 5}, 1)
	w.Close()
	if err := r.save(dir); err != nil {
		t.Fatal(err)
	}
	back, err := LoadResult(dir)
	if err != nil || len(back.Journal.Attempts) != 1 {
		t.Errorf("%+v, %v", back.Journal, err)
	}
}

func TestSameComparesEveryField(t *testing.T) {
	base := try("t01", 1, "a", 5, checker.Succeeded, "")
	for name, other := range map[string]checker.Attempt{
		"ref":    try("t02", 1, "a", 5, checker.Succeeded, ""),
		"try":    try("t01", 2, "a", 5, checker.Succeeded, ""),
		"amount": try("t01", 1, "a", 6, checker.Succeeded, ""),
		"answer": try("t01", 1, "a", 5, checker.NoAnswer, ""),
	} {
		a, b := Result{Plan: fault.Plan{Clients: 1}}, Result{Plan: fault.Plan{Clients: 1}}
		a.Journal.Attempts, b.Journal.Attempts = []checker.Attempt{base}, []checker.Attempt{other}
		if Same(a, b) {
			t.Errorf("a different %s went unnoticed", name)
		}
	}
}

func TestSameIgnoresIDsInsideProblems(t *testing.T) {
	const x, y, z = "11111111-aaaa-4bbb-8ccc-000000000001", "22222222-aaaa-4bbb-8ccc-000000000002", "33333333-aaaa-4bbb-8ccc-000000000003"
	a, b, c := result(1, firstHit("a", "")), result(1, firstHit("a", "")), result(1, firstHit("a", ""))
	a.Report.Problems = []string{"account " + x + ": balance is 1", "account " + y + ": balance is 2"}
	b.Report.Problems = []string{"account " + x + ": balance is 2", "account " + z + ": balance is 1"} // sorted by ID, so the order moved
	c.Report.Problems = []string{"account " + x + ": balance is 1", "account " + y + ": balance is 3"}
	if !Same(a, b) {
		t.Error("the same failure with new account IDs is the same result")
	}
	if Same(a, c) {
		t.Error("another balance is another result")
	}
}

func TestOrderOfFaultsMattersOnlyWithOneClient(t *testing.T) {
	x, y := fault.Fired{Rule: fault.Rule{Fault: fault.LostCommitReply, N: 1}}, fault.Fired{Rule: fault.Rule{Fault: fault.LateReply, N: 2}}
	for clients, want := range map[int]bool{1: false, 4: true} {
		a, b := result(clients, firstHit("a", "")), result(clients, firstHit("a", ""))
		a.Fired, b.Fired = []fault.Fired{x, y}, []fault.Fired{y, x}
		if Same(a, b) != want {
			t.Errorf("%d clients: Same is %v", clients, !want)
		}
		b.Fired = []fault.Fired{x, x}
		if Same(a, b) {
			t.Errorf("%d clients: other faults went unnoticed", clients)
		}
	}
}
