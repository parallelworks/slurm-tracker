package gridengine

import (
	"database/sql"
	"fmt"
	"time"

	_ "modernc.org/sqlite" // register sqlite driver
)

// Ledger records which runs have been posted, so that each one is posted once.
// The platform does not detect duplicate usage events.
type Ledger struct{ db *sql.DB }

// OpenLedger opens or creates a ledger file.
func OpenLedger(path string) (*Ledger, error) {
	db, err := sql.Open("sqlite", "file:"+path+"?_pragma=busy_timeout(10000)")
	if err != nil {
		return nil, fmt.Errorf("failed to open state file: %w", err)
	}
	db.SetMaxOpenConns(1)
	_, err = db.Exec(`
		CREATE TABLE IF NOT EXISTS runs (
			key        TEXT PRIMARY KEY,
			status     TEXT NOT NULL,
			quantity   REAL NOT NULL,
			updated_at INTEGER NOT NULL
		);`)
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("failed to initialize state file: %w", err)
	}
	return &Ledger{db: db}, nil
}

// Close closes the ledger.
func (l *Ledger) Close() error { return l.db.Close() }

// Statuses returns the status of every run in the ledger.
func (l *Ledger) Statuses() (map[string]string, error) {
	rows, err := l.db.Query(`SELECT key, status FROM runs`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := make(map[string]string)
	for rows.Next() {
		var key, status string
		if err := rows.Scan(&key, &status); err != nil {
			return nil, err
		}
		out[key] = status
	}
	return out, rows.Err()
}

// Claim marks runs as about to be posted, in one transaction. It returns the
// runs it claimed, leaving out runs already in the ledger, including runs that
// another process claimed first.
func (l *Ledger) Claim(runs []*Record) ([]*Record, error) {
	var claimed []*Record
	err := l.inTx(`INSERT OR IGNORE INTO runs (key, status, quantity, updated_at) VALUES (?, 'pending', ?, ?)`,
		func(stmt *sql.Stmt, now int64) error {
			for _, r := range runs {
				res, err := stmt.Exec(r.Key(), r.CoreHours(), now)
				if err != nil {
					return err
				}
				if n, err := res.RowsAffected(); err != nil {
					return err
				} else if n == 1 {
					claimed = append(claimed, r)
				}
			}
			return nil
		})
	return claimed, err
}

// Confirm marks claimed runs as posted.
func (l *Ledger) Confirm(runs []*Record) error {
	return l.each(`UPDATE runs SET status = 'posted', updated_at = ? WHERE key = ?`, runs, true)
}

// Release removes claims so that the runs are tried again next time.
func (l *Ledger) Release(runs []*Record) error {
	return l.each(`DELETE FROM runs WHERE key = ? AND status = 'pending'`, runs, false)
}

// ReleasePending removes every unconfirmed claim and returns how many there were.
func (l *Ledger) ReleasePending() (int64, error) {
	res, err := l.db.Exec(`DELETE FROM runs WHERE status = 'pending'`)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func (l *Ledger) each(query string, runs []*Record, withTime bool) error {
	if len(runs) == 0 {
		return nil
	}
	return l.inTx(query, func(stmt *sql.Stmt, now int64) error {
		for _, r := range runs {
			args := []any{r.Key()}
			if withTime {
				args = []any{now, r.Key()}
			}
			if _, err := stmt.Exec(args...); err != nil {
				return err
			}
		}
		return nil
	})
}

func (l *Ledger) inTx(query string, fn func(*sql.Stmt, int64) error) error {
	tx, err := l.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	stmt, err := tx.Prepare(query)
	if err != nil {
		return err
	}
	defer func() { _ = stmt.Close() }()
	if err := fn(stmt, time.Now().Unix()); err != nil {
		return err
	}
	return tx.Commit()
}
