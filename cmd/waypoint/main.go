// Command waypoint runs workers, starts demo workflows and shows run history.
//
//	waypoint migrate
//	waypoint worker  [-concurrency 4] [-lease 30s]
//	waypoint start   -workflow order|steps|links [-id ID] [-input JSON] [-steps N] [-sources a,b] [-wait]
//	waypoint show    ID [-json]
//	waypoint server  [-addr :8080]
//	waypoint demo    [-addr :8080] [-workers 2] [-selftest]
//	waypoint version
//
// Every command takes -db, or reads DATABASE_URL.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/an2743055-coder/waypoint"
	"github.com/an2743055-coder/waypoint/demo"
)

const defaultDB = "postgres://waypoint:waypoint@localhost:5433/waypoint?sslmode=disable"

// version is set at build time: go build -ldflags "-X main.version=v0.1.0".
var version = "dev"

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	cmd, args := os.Args[1], os.Args[2:]
	var err error
	switch cmd {
	case "migrate":
		err = runMigrate(args)
	case "worker":
		err = runWorker(args)
	case "start":
		err = runStart(args)
	case "show":
		err = runShow(args)
	case "server":
		err = runServer(args)
	case "demo":
		err = runDemo(args)
	case "version", "-version", "--version":
		fmt.Println("waypoint", version)
	default:
		usage()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, `usage: waypoint <command> [flags]

commands:
  migrate   create the tables
  worker    run a worker with the demo workflows
  start     start a demo workflow
  show      print a run's history
  server    serve the run history web page
  demo      serve the live demo: start a run, kill its worker, watch it finish
  version   print the version`)
	os.Exit(2)
}

func dbFlag(fs *flag.FlagSet) *string {
	def := os.Getenv("DATABASE_URL")
	if def == "" {
		def = defaultDB
	}
	return fs.String("db", def, "PostgreSQL URL (or set DATABASE_URL)")
}

func open(ctx context.Context, url string) (*waypoint.DB, error) {
	db, err := waypoint.Open(ctx, url)
	if err != nil {
		return nil, err
	}
	if err := db.Migrate(ctx); err != nil {
		db.Close()
		return nil, err
	}
	if err := demo.Setup(ctx, db); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

func runMigrate(args []string) error {
	fs := flag.NewFlagSet("migrate", flag.ExitOnError)
	url := dbFlag(fs)
	fs.Parse(args)
	db, err := open(context.Background(), *url)
	if err != nil {
		return err
	}
	db.Close()
	fmt.Println("tables ready")
	return nil
}

func runWorker(args []string) error {
	fs := flag.NewFlagSet("worker", flag.ExitOnError)
	url := dbFlag(fs)
	concurrency := fs.Int("concurrency", 4, "tasks to run in parallel")
	lease := fs.Duration("lease", 30*time.Second, "workflow task lease")
	poll := fs.Duration("poll", 200*time.Millisecond, "poll interval when idle")
	quiet := fs.Bool("quiet", false, "log warnings and errors only")
	identity := fs.String("identity", "", "name shown as the lease owner (default host:pid)")
	stdinEOF := fs.Bool("exit-on-stdin-eof", false, "stop when stdin closes (used by waypoint demo, so workers end with it)")
	fs.Parse(args)

	level := slog.LevelInfo
	if *quiet {
		level = slog.LevelWarn
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *stdinEOF {
		go func() {
			io.Copy(io.Discard, os.Stdin)
			stop()
		}()
	}
	db, err := open(ctx, *url)
	if err != nil {
		return err
	}
	defer db.Close()

	w := waypoint.NewWorker(db, waypoint.WorkerOptions{
		Concurrency: *concurrency, WorkflowTaskLease: *lease, PollInterval: *poll, Logger: logger, Identity: *identity,
	})
	demo.Register(w)
	return w.Run(ctx)
}

func runStart(args []string) error {
	fs := flag.NewFlagSet("start", flag.ExitOnError)
	url := dbFlag(fs)
	kind := fs.String("workflow", "order", "order, steps or links")
	id := fs.String("id", "", "run ID (default: generated)")
	input := fs.String("input", `{"id":"order-1","amount":4200,"email":"you@example.com"}`, "order JSON (order workflow)")
	steps := fs.Int("steps", 10, "number of steps (steps workflow)")
	sources := fs.String("sources", "https://yeager.in", "comma-separated web pages or local HTML files (links workflow)")
	wait := fs.Bool("wait", false, "wait for the result")
	fs.Parse(args)

	ctx := context.Background()
	db, err := open(ctx, *url)
	if err != nil {
		return err
	}
	defer db.Close()
	c := waypoint.NewClient(db)
	if *id == "" {
		*id = fmt.Sprintf("%s-%d", *kind, time.Now().UnixMilli())
	}

	var run *waypoint.Run
	switch *kind {
	case "order":
		var o demo.Order
		if err := json.Unmarshal([]byte(*input), &o); err != nil {
			return fmt.Errorf("bad -input: %w", err)
		}
		run, err = c.StartWorkflow(ctx, *id, demo.OrderWorkflow, o)
	case "steps":
		run, err = c.StartWorkflow(ctx, *id, demo.StepsWorkflow, *steps)
	case "links":
		var list []string
		for _, s := range strings.Split(*sources, ",") {
			s = strings.TrimSpace(s)
			if s == "" {
				continue
			}
			// Local files are stored as full paths, so any worker folder can open them.
			if !strings.HasPrefix(s, "http://") && !strings.HasPrefix(s, "https://") {
				if abs, err := filepath.Abs(s); err == nil {
					s = abs
				}
			}
			list = append(list, s)
		}
		if len(list) == 0 {
			return fmt.Errorf("-sources is empty")
		}
		run, err = c.StartWorkflow(ctx, *id, demo.LinkCheckWorkflow, list)
	default:
		return fmt.Errorf("unknown workflow %q (use order, steps or links)", *kind)
	}
	if err != nil {
		return err
	}
	fmt.Println("started", run.ID)
	if !*wait {
		return nil
	}
	var result any
	if err := run.Get(ctx, &result); err != nil {
		return err
	}
	fmt.Printf("result: %v\n", result)
	return nil
}

func runShow(args []string) error {
	fs := flag.NewFlagSet("show", flag.ExitOnError)
	url := dbFlag(fs)
	asJSON := fs.Bool("json", false, "print JSON (use it as a replay test fixture)")
	// Allow the ID before or after the flags.
	var id string
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		id, args = args[0], args[1:]
	}
	fs.Parse(args)
	if id == "" {
		id = fs.Arg(0)
	}
	if id == "" {
		return fmt.Errorf("usage: waypoint show ID [-json]")
	}

	ctx := context.Background()
	db, err := waypoint.Open(ctx, *url)
	if err != nil {
		return err
	}
	defer db.Close()
	info, err := waypoint.NewClient(db).Describe(ctx, id)
	if err != nil {
		return err
	}
	if *asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(info)
	}

	fmt.Printf("run      %s\ntype     %s\nstatus   %s\n", info.ID, info.Type, info.Status)
	if info.Result != nil {
		fmt.Printf("result   %s\n", info.Result)
	}
	if info.Error != "" {
		fmt.Printf("error    %s\n", info.Error)
	}
	fmt.Println()
	start := info.CreatedAt
	for _, ev := range info.Events {
		fmt.Printf("%4d  %+9.3fs  %-18s %s\n", ev.Seq, ev.CreatedAt.Sub(start).Seconds(), ev.Type, shorten(string(ev.Payload), 90))
	}
	for _, t := range info.Tasks {
		fmt.Printf("\npending  %s task (event %d, attempt %d) visible %s", t.Kind, t.EventSeq, t.Attempt, t.VisibleAt.Local().Format(time.TimeOnly))
		if t.LastError != "" {
			fmt.Printf(", last error: %s", t.LastError)
		}
	}
	fmt.Println()
	return nil
}

func shorten(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n-3] + "..."
}
