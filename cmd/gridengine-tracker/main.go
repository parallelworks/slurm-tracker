// Command gridengine-tracker reports Grid Engine usage to the ACTIVATE platform.
package main

import (
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	parallelworks "github.com/parallelworks/sdk/go"
	"github.com/spf13/cobra"

	"github.com/parallelworks/slurm-tracker/internal/gridengine"
)

type options struct {
	accounting, configPath, stateFile, org, server, since string
	dryRun, retryUnconfirmed                              bool
	workers                                               int
}

func main() {
	if err := execute(); err != nil {
		fmt.Fprintln(os.Stderr, "Error:", err)
		os.Exit(1)
	}
}

func execute() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return newCommand().ExecuteContext(ctx)
}

func newCommand() *cobra.Command {
	var o options
	cmd := &cobra.Command{
		Use:   "gridengine-tracker",
		Short: "Report Grid Engine usage to ACTIVATE",
		Long: "Reads a Grid Engine accounting file and posts the core hours of each finished job " +
			"to ACTIVATE allocations. Each job is posted once, so the command can run on a schedule.",
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE:          func(cmd *cobra.Command, _ []string) error { return run(cmd, &o) },
	}
	f := cmd.Flags()
	f.StringVar(&o.accounting, "accounting", "", "accounting file, usually $SGE_ROOT/default/common/accounting; .gz is accepted, and - reads standard input (required)")
	f.StringVar(&o.since, "since", "", "report jobs that ended on or after this date, as YYYY-MM-DD (required)")
	f.StringVar(&o.configPath, "config", "config.json", "file that maps Grid Engine data to allocations and SKUs")
	f.StringVar(&o.stateFile, "state-file", "gridengine-tracker.db", "file that records which jobs have been posted")
	f.StringVar(&o.org, "org", "", "ACTIVATE organization name")
	f.StringVar(&o.server, "api-server", os.Getenv("PW_PLATFORM_HOST"), "ACTIVATE address (defaults to PW_PLATFORM_HOST, then to the address in the API key)")
	f.BoolVar(&o.dryRun, "dry-run", false, "show the usage found without posting it; needs no API key")
	f.BoolVar(&o.retryUnconfirmed, "retry-unconfirmed", false, "post again jobs whose last attempt had no clear answer; check ACTIVATE first, since they may already be recorded")
	f.IntVar(&o.workers, "workers", 8, "number of simultaneous requests")
	_ = cmd.MarkFlagRequired("accounting")
	_ = cmd.MarkFlagRequired("since")
	return cmd
}

func run(cmd *cobra.Command, o *options) error {
	since, err := time.ParseInLocation("2006-01-02", o.since, time.Local)
	if err != nil {
		return fmt.Errorf("--since must be a date such as 2027-01-31")
	}
	if o.workers < 1 {
		return errors.New("--workers must be at least 1")
	}

	cfg, err := gridengine.LoadConfig(o.configPath)
	if err != nil {
		if !o.dryRun || cmd.Flags().Changed("config") || !errors.Is(err, os.ErrNotExist) {
			return err
		}
		cfg = &gridengine.Config{}
	}

	plan, err := readPlan(o.accounting, since)
	if err != nil {
		return err
	}
	out := cmd.OutOrStdout()
	printPlan(out, plan)
	if formatErr := plan.CheckFormat(); formatErr != nil {
		return formatErr
	}
	if o.dryRun {
		printTotals(out, plan, cfg)
		_, _ = fmt.Fprintln(out, "\nDry run: nothing was posted.")
		return nil
	}

	post, err := newPoster(o)
	if err != nil {
		return err
	}
	ledger, err := gridengine.OpenLedger(o.stateFile)
	if err != nil {
		return err
	}
	defer func() { _ = ledger.Close() }()
	if o.retryUnconfirmed {
		n, releaseErr := ledger.ReleasePending()
		if releaseErr != nil {
			return fmt.Errorf("failed to write state file: %w", releaseErr)
		}
		_, _ = fmt.Fprintf(out, "Retrying %d unconfirmed jobs.\n", n)
	}

	res, err := gridengine.Import(cmd.Context(), plan, cfg, ledger, post, o.workers)
	printResult(out, res)
	if err != nil {
		return err
	}
	if res.Failures > 0 {
		return fmt.Errorf("%d jobs failed, first error: %w", res.Failures, res.FirstError)
	}
	if res.Unconfirmed > 0 {
		return fmt.Errorf("%d jobs are unconfirmed from an earlier run", res.Unconfirmed)
	}
	return nil
}

func readPlan(path string, since time.Time) (*gridengine.Plan, error) {
	var r io.Reader = os.Stdin
	if path != "-" {
		file, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		defer func() { _ = file.Close() }()
		r = file
		if strings.HasSuffix(path, ".gz") {
			gz, err := gzip.NewReader(file)
			if err != nil {
				return nil, err
			}
			r = gz
		}
	}
	return gridengine.BuildPlan(r, since)
}

func newPoster(o *options) (gridengine.Poster, error) {
	key := os.Getenv("PW_API_KEY")
	if key == "" {
		return nil, errors.New("set PW_API_KEY to an ACTIVATE API key")
	}
	if o.org == "" {
		return nil, errors.New("--org is required")
	}
	server := o.server
	if server == "" && parallelworks.IsAPIKey(key) {
		if host, err := parallelworks.ExtractPlatformHost(key); err == nil {
			server = host
		}
	}
	if server == "" {
		return nil, errors.New("set PW_PLATFORM_HOST or use --api-server")
	}
	if !strings.Contains(server, "://") {
		server = "https://" + server
	}
	client, err := parallelworks.NewClientWithResponses(server, parallelworks.WithAPIKey(key),
		parallelworks.WithHTTPClient(&http.Client{Timeout: 60 * time.Second}))
	if err != nil {
		return nil, fmt.Errorf("failed to create API client: %w", err)
	}
	return func(ctx context.Context, allocation string, event *parallelworks.PostUsageEventInput) error {
		resp, err := client.CreateUsageEventWithResponse(ctx, o.org, allocation, *event)
		if err != nil {
			var opErr *net.OpError
			if errors.As(err, &opErr) && opErr.Op == "dial" {
				return fmt.Errorf("%w: %w", gridengine.ErrRejected, err)
			}
			return err
		}
		switch code := resp.StatusCode(); {
		case code >= 200 && code < 300:
			return nil
		case code >= 400 && code < 500:
			return fmt.Errorf("%w: allocation %q, SKU %q: %s: %s", gridengine.ErrRejected,
				allocation, event.Sku, resp.Status(), strings.TrimSpace(string(resp.Body)))
		default:
			return fmt.Errorf("unexpected answer from the platform: %s", resp.Status())
		}
	}, nil
}

func printPlan(w io.Writer, p *gridengine.Plan) {
	_, _ = fmt.Fprintf(w, "Read %d accounting records. %d jobs to report, %.1f core hours.\n",
		p.Lines, len(p.Runs), p.CoreHours())
	for _, s := range []struct {
		n    int
		what string
	}{
		{p.BeforeDate, "ended before the start date"},
		{p.NotStarted, "never started or ran for no time"},
		{p.PETasks, "are tasks of a parallel job already counted"},
		{p.Duplicates, "are repeats"},
		{len(p.Invalid), "could not be read"},
	} {
		if s.n > 0 {
			_, _ = fmt.Fprintf(w, "Skipped %d that %s.\n", s.n, s.what)
		}
	}
}

func printTotals(w io.Writer, p *gridengine.Plan, cfg *gridengine.Config) {
	target := func(r *gridengine.Record) string {
		a, s := cfg.Target(r)
		if a == "" || s == "" {
			return "(not mapped)"
		}
		return a + ", " + s
	}
	for _, t := range []struct {
		title string
		fn    func(*gridengine.Record) string
	}{
		{"Allocation, SKU", target},
		{"Queue", func(r *gridengine.Record) string { return r.Queue }},
		{"Project", func(r *gridengine.Record) string { return r.Project }},
		{"Department", func(r *gridengine.Record) string { return r.Department }},
		{"Unix group", func(r *gridengine.Record) string { return r.Group }},
		{"User", func(r *gridengine.Record) string { return r.Owner }},
	} {
		tw := tabwriter.NewWriter(w, 0, 0, 3, ' ', 0)
		_, _ = fmt.Fprintf(tw, "\n%s\tJobs\tCore hours\n", t.title)
		for _, total := range p.Totals(t.fn) {
			_, _ = fmt.Fprintf(tw, "%s\t%d\t%.1f\n", total.Name, total.Runs, total.CoreHours)
		}
		_ = tw.Flush()
	}
}

func printResult(w io.Writer, r gridengine.Result) {
	_, _ = fmt.Fprintf(w, "Posted %d jobs, %.1f core hours. %d were already posted.\n",
		r.Posted, r.PostedCoreHours, r.AlreadyPosted)
	if r.Unmapped > 0 {
		_, _ = fmt.Fprintf(w, "%d jobs have no allocation or SKU in the config file. Run with --dry-run to see which.\n", r.Unmapped)
	}
	if r.Rejected > 0 {
		_, _ = fmt.Fprintf(w, "%d jobs were not accepted and will be tried again next time.\n", r.Rejected)
	}
	if r.Unconfirmed > 0 {
		_, _ = fmt.Fprintf(w, "%d jobs may or may not have been recorded. Check ACTIVATE, then use --retry-unconfirmed if they are missing.\n", r.Unconfirmed)
	}
}
