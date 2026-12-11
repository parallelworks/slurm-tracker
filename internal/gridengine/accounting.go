// Package gridengine reads Grid Engine accounting files and reports the usage
// they contain to the ACTIVATE platform.
package gridengine

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// Field positions in an accounting(5) record, counted from zero. Positions up
// to and including the category are the same in the Grid Engine releases this
// package supports; newer releases append fields at the end.
const (
	fieldQueue     = 0
	fieldHost      = 1
	fieldGroup     = 2
	fieldOwner     = 3
	fieldJobName   = 4
	fieldJobID     = 5
	fieldAccount   = 6
	fieldStart     = 9
	fieldEnd       = 10
	fieldFailed    = 11
	fieldExit      = 12
	fieldProject   = 31
	fieldDept      = 32
	fieldSlots     = 34
	fieldTask      = 35
	fieldPETask    = 41
	minFields      = 43
	millisEpochMin = int64(100_000_000_000)
)

// Record is one finished run of a Grid Engine job or array task.
type Record struct {
	JobID      int64
	TaskID     int64 // 0 when the job is not an array job
	JobName    string
	Owner      string
	Group      string
	Project    string
	Department string
	Account    string
	Queue      string
	Host       string
	Slots      int
	Start      time.Time
	End        time.Time
	Failed     int
	ExitStatus int

	// PETask is set on records for individual tasks of a parallel job. The
	// job's own record already covers their slots.
	PETask bool
}

// Started reports whether the job ran. Jobs that failed before starting have
// zero start and end times.
func (r *Record) Started() bool {
	return r.Start.Unix() > 0 && r.End.After(r.Start)
}

// CoreHours returns the slots held multiplied by the time they were held.
func (r *Record) CoreHours() float64 {
	if !r.Started() {
		return 0
	}
	return float64(r.Slots) * r.End.Sub(r.Start).Hours()
}

// Key identifies one run of a job. A rescheduled job has one record per run,
// and job numbers wrap around, so the start time is part of the key.
func (r *Record) Key() string {
	return fmt.Sprintf("%d.%d.%d", r.JobID, r.TaskID, r.Start.UnixMilli())
}

// LineError describes an accounting line that could not be read.
type LineError struct {
	Line int
	Err  error
}

func (e LineError) Error() string { return fmt.Sprintf("line %d: %v", e.Line, e.Err) }

// Scan reads accounting records from r and calls fn for each one. Comments and
// blank lines are skipped. Lines that cannot be parsed are returned.
func Scan(r io.Reader, fn func(*Record)) (lines int, invalid []LineError, err error) {
	br := bufio.NewReaderSize(r, 1<<20)
	for n := 1; ; n++ {
		text, readErr := br.ReadString('\n')
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return lines, invalid, readErr
		}
		text = strings.TrimRight(text, "\r\n")
		if len(text) > 1 && !strings.HasPrefix(text, "#") {
			lines++
			if rec, perr := ParseRecord(text); perr != nil {
				invalid = append(invalid, LineError{Line: n, Err: perr})
			} else {
				fn(rec)
			}
		}
		if readErr != nil {
			return lines, invalid, nil
		}
	}
}

// ParseRecord parses one line of an accounting file.
func ParseRecord(line string) (*Record, error) {
	f := strings.Split(line, ":")
	if len(f) < minFields {
		return nil, fmt.Errorf("expected at least %d fields, found %d", minFields, len(f))
	}

	rec := &Record{
		Queue:      f[fieldQueue],
		Host:       f[fieldHost],
		Group:      f[fieldGroup],
		Owner:      f[fieldOwner],
		JobName:    f[fieldJobName],
		Account:    f[fieldAccount],
		Project:    f[fieldProject],
		Department: f[fieldDept],
	}

	var err error
	if rec.JobID, err = parseInt(f, fieldJobID, "job number"); err != nil {
		return nil, err
	}
	if rec.TaskID, err = parseInt(f, fieldTask, "task number"); err != nil {
		return nil, err
	}
	slots, err := parseInt(f, fieldSlots, "slots")
	if err != nil {
		return nil, err
	}
	if slots < 0 {
		return nil, fmt.Errorf("slots is negative: %d", slots)
	}
	rec.Slots = int(slots)
	failed, err := parseInt(f, fieldFailed, "failed")
	if err != nil {
		return nil, err
	}
	rec.Failed = int(failed)
	exit, err := parseInt(f, fieldExit, "exit status")
	if err != nil {
		return nil, err
	}
	rec.ExitStatus = int(exit)
	if rec.Start, err = parseEpoch(f, fieldStart, "start time"); err != nil {
		return nil, err
	}
	if rec.End, err = parseEpoch(f, fieldEnd, "end time"); err != nil {
		return nil, err
	}
	if rec.Owner == "" {
		return nil, errors.New("owner is empty")
	}

	peTask, err := peTaskID(f)
	if err != nil {
		return nil, err
	}
	rec.PETask = peTask != "NONE"
	return rec, nil
}

// peTaskPattern matches a parallel task identifier, such as 1.node2.
var peTaskPattern = regexp.MustCompile(`^\d+\.\S+$`)

// peTaskID returns the parallel task identifier. It follows the job category,
// which may itself contain colons, so it is found by its form and by the
// numeric fields on either side of it.
func peTaskID(f []string) (string, error) {
	for i := fieldPETask; i+1 < len(f); i++ {
		id := f[i]
		if id != "NONE" && (isNumber(id) || !peTaskPattern.MatchString(id)) {
			continue
		}
		if isNumber(f[i-1]) && isNumber(f[i+1]) {
			return id, nil
		}
	}
	return "", errors.New("parallel task identifier not found")
}

func isNumber(s string) bool {
	_, err := strconv.ParseFloat(s, 64)
	return err == nil
}

func parseInt(f []string, i int, name string) (int64, error) {
	if f[i] == "" || f[i] == "undefined" || f[i] == "NONE" {
		return 0, nil
	}
	v, err := strconv.ParseInt(f[i], 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%s is not a number: %q", name, f[i])
	}
	return v, nil
}

// parseEpoch parses a Unix timestamp. Grid Engine releases differ in whether
// they write seconds or milliseconds, so both are accepted.
func parseEpoch(f []string, i int, name string) (time.Time, error) {
	v, err := parseInt(f, i, name)
	if err != nil {
		return time.Time{}, err
	}
	if v >= millisEpochMin {
		return time.UnixMilli(v), nil
	}
	return time.Unix(v, 0), nil
}
