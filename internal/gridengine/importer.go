package gridengine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"sync"
	"time"

	parallelworks "github.com/parallelworks/sdk/go"
)

// ErrRejected means a usage event was refused or never sent, so it is known
// not to have been recorded.
var ErrRejected = errors.New("not accepted by the platform")

// maxFailures is how many runs can fail before an import stops.
const maxFailures = 20

// Poster sends one usage event to an allocation. It returns an error wrapping
// ErrRejected when the event is known not to have been recorded.
type Poster func(ctx context.Context, allocation string, event *parallelworks.PostUsageEventInput) error

// Plan is the usage found in an accounting file.
type Plan struct {
	Lines      int
	Invalid    []LineError
	PETasks    int
	NotStarted int
	BeforeDate int
	Duplicates int
	Runs       []*Record
}

// BuildPlan reads an accounting file and selects the runs that ended at or
// after since.
func BuildPlan(r io.Reader, since time.Time) (*Plan, error) {
	p := &Plan{}
	seen := make(map[string]bool)
	lines, invalid, err := Scan(r, func(rec *Record) {
		switch {
		case rec.PETask:
			p.PETasks++
		case !rec.Started() || rec.Slots == 0:
			p.NotStarted++
		case rec.End.Before(since):
			p.BeforeDate++
		case seen[rec.Key()]:
			p.Duplicates++
		default:
			seen[rec.Key()] = true
			p.Runs = append(p.Runs, rec)
		}
	})
	if err != nil {
		return nil, fmt.Errorf("failed to read accounting file: %w", err)
	}
	p.Lines, p.Invalid = lines, invalid
	return p, nil
}

// CheckFormat returns an error when too many lines could not be read, which
// means the file is not in a supported format.
func (p *Plan) CheckFormat() error {
	limit := p.Lines / 100
	if limit < 1 {
		limit = 1 // the last line may still be being written
	}
	if len(p.Invalid) > limit || (p.Lines > 0 && len(p.Invalid) == p.Lines) {
		return fmt.Errorf("%d of %d lines could not be read, first error: %w",
			len(p.Invalid), p.Lines, p.Invalid[0])
	}
	return nil
}

// Total is usage added up under one heading.
type Total struct {
	Name      string
	Runs      int
	CoreHours float64
}

// Totals adds up the plan's usage by the value fn returns, largest first.
func (p *Plan) Totals(fn func(*Record) string) []Total {
	byName := make(map[string]*Total)
	for _, r := range p.Runs {
		name := fn(r)
		t := byName[name]
		if t == nil {
			t = &Total{Name: name}
			byName[name] = t
		}
		t.Runs++
		t.CoreHours += r.CoreHours()
	}
	out := make([]Total, 0, len(byName))
	for _, t := range byName {
		out = append(out, *t)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].CoreHours != out[j].CoreHours {
			return out[i].CoreHours > out[j].CoreHours
		}
		return out[i].Name < out[j].Name
	})
	return out
}

// Result counts what happened to each run in an import.
type Result struct {
	Posted          int
	PostedCoreHours float64
	AlreadyPosted   int
	Unmapped        int
	Rejected        int
	Unconfirmed     int // may or may not have been recorded by the platform
	Failures        int // rejected or unconfirmed during this import
	FirstError      error
}

// Event returns the usage event for a record.
func Event(r *Record, sku, cluster string) parallelworks.PostUsageEventInput {
	metadata := map[string]any{
		"jobId":      r.JobID,
		"jobName":    r.JobName,
		"queue":      r.Queue,
		"host":       r.Host,
		"slots":      r.Slots,
		"group":      r.Group,
		"project":    r.Project,
		"department": r.Department,
		"scheduler":  "gridengine",
	}
	if r.TaskID != 0 {
		metadata["taskId"] = r.TaskID
	}
	if cluster != "" {
		metadata["cluster"] = cluster
	}
	owner := r.Owner
	return parallelworks.PostUsageEventInput{
		Quantity:  r.CoreHours(),
		Sku:       sku,
		StartedAt: r.Start,
		EndedAt:   r.End,
		User:      &owner,
		Metadata:  &metadata,
	}
}

// batchSize is how many runs are claimed in the ledger at a time.
const batchSize = 200

// errNotSent marks runs left unsent because the import stopped.
var errNotSent = fmt.Errorf("%w: not sent", ErrRejected)

// Import posts every run in the plan that is not already in the ledger.
func Import(ctx context.Context, p *Plan, cfg *Config, ledger *Ledger, post Poster, workers int) (Result, error) {
	var res Result
	statuses, err := ledger.Statuses()
	if err != nil {
		return res, fmt.Errorf("failed to read state file: %w", err)
	}

	var todo []*Record
	for _, rec := range p.Runs {
		switch statuses[rec.Key()] {
		case "posted":
			res.AlreadyPosted++
		case "pending":
			res.Unconfirmed++
		default:
			if allocation, sku := cfg.Target(rec); allocation == "" || sku == "" {
				res.Unmapped++
			} else {
				todo = append(todo, rec)
			}
		}
	}

	for start := 0; start < len(todo) && ctx.Err() == nil && res.Failures < maxFailures; start += batchSize {
		batch := todo[start:min(start+batchSize, len(todo))]
		claimed, err := ledger.Claim(batch)
		if err != nil {
			return res, fmt.Errorf("failed to write state file: %w", err)
		}
		res.AlreadyPosted += len(batch) - len(claimed)

		errs := postAll(ctx, claimed, cfg, post, workers, maxFailures-res.Failures)
		var posted, release []*Record
		for i, rec := range claimed {
			switch e := errs[i]; {
			case e == nil:
				posted = append(posted, rec)
				res.Posted++
				res.PostedCoreHours += rec.CoreHours()
			case errors.Is(e, errNotSent):
				release = append(release, rec)
			case errors.Is(e, ErrRejected):
				release = append(release, rec)
				res.Rejected++
			default:
				res.Unconfirmed++
			}
			if errs[i] != nil && !errors.Is(errs[i], errNotSent) {
				res.Failures++
				if res.FirstError == nil {
					res.FirstError = fmt.Errorf("job %d: %w", rec.JobID, errs[i])
				}
			}
		}
		if err := ledger.Confirm(posted); err != nil {
			return res, fmt.Errorf("failed to write state file: %w", err)
		}
		if err := ledger.Release(release); err != nil {
			return res, fmt.Errorf("failed to write state file: %w", err)
		}
	}
	return res, ctx.Err()
}

// postAll posts runs concurrently and returns an error for each run. It stops
// sending once the context ends or failures reach the limit.
func postAll(ctx context.Context, runs []*Record, cfg *Config, post Poster, workers, failureLimit int) []error {
	errs := make([]error, len(runs))
	var (
		mu       sync.Mutex
		failures int
		wg       sync.WaitGroup
		sem      = make(chan struct{}, workers)
	)
	for i, rec := range runs {
		mu.Lock()
		stop := failures >= failureLimit
		mu.Unlock()
		if stop || ctx.Err() != nil {
			errs[i] = errNotSent
			continue
		}
		sem <- struct{}{}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			allocation, sku := cfg.Target(rec)
			event := Event(rec, sku, cfg.Cluster)
			err := post(ctx, allocation, &event)
			errs[i] = err
			if err != nil {
				mu.Lock()
				failures++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	return errs
}

// CoreHours returns the total core hours in the plan.
func (p *Plan) CoreHours() float64 {
	var sum float64
	for _, r := range p.Runs {
		sum += r.CoreHours()
	}
	return sum
}
