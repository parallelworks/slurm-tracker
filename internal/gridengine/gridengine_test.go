package gridengine

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	parallelworks "github.com/parallelworks/sdk/go"
)

// line builds an accounting record. Overrides replace fields by position.
func line(override map[int]string) string {
	f := make([]string, 45)
	for i := range f {
		f[i] = "0"
	}
	f[fieldQueue], f[fieldHost], f[fieldGroup], f[fieldOwner] = "main.q", "node1", "lab", "alice"
	f[fieldJobName], f[fieldJobID], f[fieldAccount] = "align", "101", "sge"
	f[fieldStart], f[fieldEnd] = "1800000000", "1800007200"
	f[fieldProject], f[fieldDept], f[33] = "proj1", "defaultdepartment", "smp"
	f[fieldSlots], f[fieldTask] = "4", "0"
	f[39] = "-U users -pe smp 4"
	f[40], f[fieldPETask], f[42] = "0.000", "NONE", "1024.000"
	for i, v := range override {
		f[i] = v
	}
	return strings.Join(f, ":")
}

func parse(t *testing.T, override map[int]string) *Record {
	t.Helper()
	r, err := ParseRecord(line(override))
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestParseRecord(t *testing.T) {
	r := parse(t, nil)
	if r.JobID != 101 || r.Owner != "alice" || r.Queue != "main.q" || r.Project != "proj1" || r.Slots != 4 {
		t.Fatalf("unexpected record: %+v", r)
	}
	if got := r.CoreHours(); got != 8 {
		t.Errorf("core hours = %v, want 8", got)
	}
}

func TestMillisecondTimes(t *testing.T) {
	r := parse(t, map[int]string{fieldStart: "1800000000500", fieldEnd: "1800003600500"})
	if got := r.CoreHours(); got != 4 {
		t.Errorf("core hours = %v, want 4", got)
	}
	if r.Start.Unix() != 1800000000 {
		t.Errorf("start = %v", r.Start)
	}
}

func TestExtraTrailingFields(t *testing.T) {
	text := line(nil) + ":class:NONE:submithost:/home/alice:qsub run.sh:7200.1"
	if _, err := ParseRecord(text); err != nil {
		t.Fatal(err)
	}
}

func TestColonInCategory(t *testing.T) {
	for _, category := range []string{"-binding linear:4", "-binding linear:4:2", "-l h_rt=24:00:00 -pe smp 4"} {
		if r := parse(t, map[int]string{39: category}); r.PETask {
			t.Errorf("%s: ordinary job read as a parallel task", category)
		}
	}
	r := parse(t, map[int]string{39: "-binding linear:4", fieldPETask: "1.node2"})
	if !r.PETask {
		t.Error("parallel task read as an ordinary job")
	}
}

func TestInvalidRecords(t *testing.T) {
	for name, text := range map[string]string{
		"short":       "main.q:node1:lab",
		"slots":       line(map[int]string{fieldSlots: "four"}),
		"start":       line(map[int]string{fieldStart: "yesterday"}),
		"negative":    line(map[int]string{fieldSlots: "-1"}),
		"empty owner": line(map[int]string{fieldOwner: ""}),
	} {
		if _, err := ParseRecord(text); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
}

func TestBuildPlan(t *testing.T) {
	text := strings.Join([]string{
		"# Version: 8.5.4",
		"",
		line(nil),
		line(nil), // repeat of the same run
		line(map[int]string{fieldStart: "1800010000", fieldEnd: "1800013600"}), // same job rescheduled
		line(map[int]string{fieldTask: "1"}),
		line(map[int]string{fieldTask: "2"}),
		line(map[int]string{fieldPETask: "1.node2"}),
		line(map[int]string{fieldJobID: "102", fieldStart: "0", fieldEnd: "0", fieldFailed: "26"}),
		line(map[int]string{fieldJobID: "103", fieldStart: "1600000000", fieldEnd: "1600003600"}),
	}, "\n") // the last line has no newline
	p, err := BuildPlan(strings.NewReader(text), time.Unix(1700000000, 0))
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Runs) != 4 || p.Duplicates != 1 || p.PETasks != 1 || p.NotStarted != 1 || p.BeforeDate != 1 || p.Lines != 8 {
		t.Fatalf("unexpected plan: runs %d, %+v", len(p.Runs), p)
	}
	if got := p.CoreHours(); got != 28 {
		t.Errorf("core hours = %v, want 28", got)
	}
}

func TestCheckFormat(t *testing.T) {
	for _, tc := range []struct {
		text string
		ok   bool
	}{
		{line(nil) + "\n" + line(nil)[:40], true}, // last line still being written
		{"not an accounting file\nat all\nreally", false},
		{"one bad line", false},
		{"", true},
	} {
		p, err := BuildPlan(strings.NewReader(tc.text), time.Time{})
		if err != nil {
			t.Fatal(err)
		}
		if err := p.CheckFormat(); (err == nil) != tc.ok {
			t.Errorf("%.20q: CheckFormat = %v, want ok %v", tc.text, err, tc.ok)
		}
	}
}

func TestTarget(t *testing.T) {
	cfg := &Config{
		GroupBy:     []string{"project", "group"},
		Allocations: map[string]string{"proj1": "proj1-onprem", "lab": "lab-onprem"},
		Queues:      map[string]string{"gpu.q": "gpu"},
		DefaultSku:  "cpu",
	}
	for _, tc := range []struct {
		override        map[int]string
		allocation, sku string
	}{
		{nil, "proj1-onprem", "cpu"},
		{map[int]string{fieldProject: "NONE"}, "lab-onprem", "cpu"},
		{map[int]string{fieldProject: "NONE", fieldGroup: "other"}, "", "cpu"},
		{map[int]string{fieldQueue: "gpu.q"}, "proj1-onprem", "gpu"},
	} {
		a, s := cfg.Target(parse(t, tc.override))
		if a != tc.allocation || s != tc.sku {
			t.Errorf("%v: got %q %q, want %q %q", tc.override, a, s, tc.allocation, tc.sku)
		}
	}
}

// fakePlatform records events and returns a chosen error.
type fakePlatform struct {
	mu     sync.Mutex
	events []parallelworks.PostUsageEventInput
	err    error
}

func (f *fakePlatform) post(_ context.Context, _ string, e *parallelworks.PostUsageEventInput) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return f.err
	}
	f.events = append(f.events, *e)
	return nil
}

func (f *fakePlatform) total() float64 {
	var sum float64
	for _, e := range f.events {
		sum += e.Quantity
	}
	return sum
}

func testPlan(t *testing.T, n int) *Plan {
	t.Helper()
	lines := make([]string, n)
	for i := range lines {
		lines[i] = line(map[int]string{fieldJobID: fmt.Sprint(1000 + i)})
	}
	p, err := BuildPlan(strings.NewReader(strings.Join(lines, "\n")), time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func testLedger(t *testing.T) *Ledger {
	t.Helper()
	l, err := OpenLedger(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	return l
}

var testConfig = &Config{GroupBy: []string{"project"}, DefaultAllocation: "a", DefaultSku: "cpu"}

func mustImport(t *testing.T, p *Plan, cfg *Config, l *Ledger, post Poster) Result {
	t.Helper()
	res, err := Import(context.Background(), p, cfg, l, post, 8)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func TestImportPostsEachRunOnce(t *testing.T) {
	platform, ledger, plan := &fakePlatform{}, testLedger(t), testPlan(t, 200)
	if res := mustImport(t, plan, testConfig, ledger, platform.post); res.Posted != 200 {
		t.Fatalf("posted %d, want 200", res.Posted)
	}
	res := mustImport(t, plan, testConfig, ledger, platform.post)
	if res.Posted != 0 || res.AlreadyPosted != 200 {
		t.Fatalf("second import: %+v", res)
	}
	if got := platform.total(); math.Abs(got-1600) > 1e-9 {
		t.Errorf("core hours posted = %v, want 1600", got)
	}
	e := platform.events[0]
	if *e.User != "alice" || e.Sku != "cpu" || (*e.Metadata)["scheduler"] != "gridengine" {
		t.Errorf("unexpected event: %+v", e)
	}
}

func TestTwoImportsAtOncePostOnce(t *testing.T) {
	platform, plan := &fakePlatform{}, testPlan(t, 200)
	path := filepath.Join(t.TempDir(), "state.db")
	var wg sync.WaitGroup
	for range 2 {
		l, err := OpenLedger(path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = l.Close() })
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := Import(context.Background(), plan, testConfig, l, platform.post, 4); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if len(platform.events) != 200 {
		t.Errorf("posted %d events, want 200", len(platform.events))
	}
}

func TestRejectedRunsAreRetried(t *testing.T) {
	platform, ledger, plan := &fakePlatform{err: fmt.Errorf("%w: no such allocation", ErrRejected)}, testLedger(t), testPlan(t, 3)
	if res := mustImport(t, plan, testConfig, ledger, platform.post); res.Rejected != 3 {
		t.Fatalf("unexpected result: %+v", res)
	}
	platform.err = nil
	if res := mustImport(t, plan, testConfig, ledger, platform.post); res.Posted != 3 {
		t.Fatalf("retry: %+v", res)
	}
}

func TestUnclearAnswersAreNotRetriedAutomatically(t *testing.T) {
	platform, ledger, plan := &fakePlatform{err: errors.New("connection reset")}, testLedger(t), testPlan(t, 3)
	if res := mustImport(t, plan, testConfig, ledger, platform.post); res.Unconfirmed != 3 {
		t.Fatalf("unexpected result: %+v", res)
	}
	platform.err = nil
	if res := mustImport(t, plan, testConfig, ledger, platform.post); res.Posted != 0 || res.Unconfirmed != 3 {
		t.Fatalf("second import: %+v", res)
	}
	if n, err := ledger.ReleasePending(); err != nil || n != 3 {
		t.Fatalf("released %d, %v", n, err)
	}
	if res := mustImport(t, plan, testConfig, ledger, platform.post); res.Posted != 3 {
		t.Fatalf("after release: %+v", res)
	}
}

func TestUnmappedRunsAreNotPosted(t *testing.T) {
	platform, ledger, plan := &fakePlatform{}, testLedger(t), testPlan(t, 3)
	if res := mustImport(t, plan, &Config{DefaultSku: "cpu"}, ledger, platform.post); res.Unmapped != 3 || len(platform.events) != 0 {
		t.Fatalf("unexpected result: %+v", res)
	}
	if res := mustImport(t, plan, testConfig, ledger, platform.post); res.Posted != 3 {
		t.Fatalf("after mapping: %+v", res)
	}
}

func TestImportStopsWhenEverythingFails(t *testing.T) {
	platform, ledger, plan := &fakePlatform{err: errors.New("timeout")}, testLedger(t), testPlan(t, 500)
	res := mustImport(t, plan, testConfig, ledger, platform.post)
	if res.Failures < maxFailures || res.Failures > maxFailures+8 {
		t.Fatalf("stopped after %d failures", res.Failures)
	}
	platform.err = nil
	if again := mustImport(t, plan, testConfig, ledger, platform.post); again.Posted != 500-res.Failures {
		t.Fatalf("second import: %+v", again)
	}
}

// The file holds records written by Son of Grid Engine 8.1.9.
func TestSampleAccountingFile(t *testing.T) {
	file, err := os.Open("testdata/accounting-8.1.9.txt")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	p, err := BuildPlan(file, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	// Job 5 never started, job 4 ran for no time, and job 6 has one parallel task.
	if p.Lines != 9 || len(p.Runs) != 6 || p.NotStarted != 2 || p.PETasks != 1 || len(p.Invalid) != 0 {
		t.Fatalf("unexpected plan: %d runs, %+v", len(p.Runs), p)
	}
	// plain 1x4s, par 4x5s, inh 2x5s, arr 3 tasks of 1x3s.
	if got := p.CoreHours() * 3600; math.Abs(got-43) > 1e-6 {
		t.Errorf("core seconds = %v, want 43", got)
	}
}
