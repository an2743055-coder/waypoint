package main

// The live demo: a web page where a visitor starts a run, kills the worker
// process that is running it, and watches another worker finish it.
//
//	waypoint demo [-addr :8080] [-workers 2] [-steps 8] [-step-ms 1500]
//	waypoint demo -selftest     do the same once without a browser, check the result, exit
//	waypoint demo -check URL    the same against a demo that is already running, e.g. a deployed one
//
// The command starts the workers itself, as child processes running
// "waypoint worker", so that it can kill one with no warning (like a power
// cut) and start it again a few seconds later.

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/an2743055-coder/waypoint"
	"github.com/an2743055-coder/waypoint/demo"
	"github.com/jackc/pgx/v5"
)

//go:embed livedemo.html
var liveDemoPage []byte

const (
	liveWorkflowType = "demo.LiveDemoWorkflow"
	workerTaskLease  = 5 * time.Second // -lease passed to the workers, for workflow tasks
)

func runDemo(args []string) error {
	fs := flag.NewFlagSet("demo", flag.ExitOnError)
	url := dbFlag(fs)
	addr := fs.String("addr", defaultDemoAddr(), "listen address (default :$PORT when PORT is set)")
	workers := fs.Int("workers", 2, "worker processes to run")
	steps := fs.Int("steps", 8, "steps per run")
	stepMs := fs.Int("step-ms", 1500, "how long each step takes, in milliseconds")
	restartAfter := fs.Duration("restart-after", 10*time.Second, "start a killed worker again after this long")
	maxRunning := fs.Int("max-running", 20, "refuse new runs while this many are running")
	keep := fs.Duration("keep", time.Hour, "delete live demo runs this long after their last change (0 = never)")
	selftest := fs.Bool("selftest", false, "start a run, kill its worker during step 3, check the result and exit")
	check := fs.String("check", "", "run the self-test against a demo already running at this URL, then exit")
	fs.Parse(args)

	if *check != "" {
		return selfTest(context.Background(), strings.TrimRight(*check, "/"))
	}

	maxStepMs := int((demo.LiveStepTimeout - time.Second) / time.Millisecond)
	switch {
	case *workers < 2:
		return errors.New("-workers must be at least 2: one gets killed, another finishes the run")
	case *steps < 3 || *steps > 50:
		return errors.New("-steps must be between 3 and 50")
	case *stepMs < 100 || *stepMs > maxStepMs:
		return fmt.Errorf("-step-ms must be between 100 and %d (the step's lease is %s)", maxStepMs, demo.LiveStepTimeout)
	case *restartAfter <= max(demo.LiveStepTimeout, workerTaskLease):
		// A restarted worker reuses its name, so it must come back only after
		// every lease its previous process held has run out.
		return fmt.Errorf("-restart-after must be longer than %s, the longest lease", max(demo.LiveStepTimeout, workerTaskLease))
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	db, err := open(ctx, *url)
	if err != nil {
		return err
	}
	defer db.Close()

	bin, err := os.Executable()
	if err != nil {
		return err
	}
	sup := newSupervisor(bin, *url, *workers, *restartAfter)
	if err := sup.startAll(); err != nil {
		return err
	}
	defer sup.stopAll()

	s := &demoServer{
		db: db, c: waypoint.NewClient(db), sup: sup,
		steps: *steps, stepMs: *stepMs, maxRunning: *maxRunning, restartAfter: *restartAfter,
		kills: map[string][]killView{},
	}
	if *keep > 0 {
		go s.janitor(ctx, *keep)
	}

	listen := *addr
	if *selftest {
		listen = "127.0.0.1:0"
	}
	ln, err := net.Listen("tcp", listen)
	if err != nil {
		return err
	}
	srv := &http.Server{
		Handler:           s.routes(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	go srv.Serve(ln)
	defer srv.Close()

	if *selftest {
		return selfTest(ctx, "http://"+ln.Addr().String())
	}
	log.Printf("live demo on http://%s with %d workers", ln.Addr(), *workers)
	<-ctx.Done()
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return srv.Shutdown(shutdown)
}

func defaultDemoAddr() string {
	if p := os.Getenv("PORT"); p != "" {
		return ":" + p
	}
	return "localhost:8080"
}

// ---------- worker processes ----------

var (
	errNoSuchWorker = errors.New("no such worker")
	errWorkerDead   = errors.New("worker already dead")
	errLastWorker   = errors.New("last live worker")
)

// supervisor runs the worker processes, kills one on request and starts it
// again after restartAfter.
type supervisor struct {
	bin, dbURL   string
	restartAfter time.Duration

	mu       sync.Mutex
	procs    []*workerProc
	stopping bool
}

type workerProc struct {
	name      string
	cmd       *exec.Cmd
	stdin     io.WriteCloser // kept open while the worker should run
	alive     bool
	starts    int
	restartAt time.Time
}

func newSupervisor(bin, dbURL string, n int, restartAfter time.Duration) *supervisor {
	s := &supervisor{bin: bin, dbURL: dbURL, restartAfter: restartAfter}
	for i := 1; i <= n; i++ {
		s.procs = append(s.procs, &workerProc{name: fmt.Sprintf("worker-%d", i)})
	}
	return s
}

func (s *supervisor) startAll() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, p := range s.procs {
		if err := s.startLocked(p); err != nil {
			return err
		}
	}
	return nil
}

// startLocked starts p's process. s.mu must be held.
func (s *supervisor) startLocked(p *workerProc) error {
	cmd := exec.Command(s.bin, "worker", "-identity", p.name, "-concurrency", "4",
		"-lease", workerTaskLease.String(), "-poll", "100ms", "-quiet", "-exit-on-stdin-eof")
	cmd.Env = append(os.Environ(), "DATABASE_URL="+s.dbURL)
	cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
	// The worker stops when this pipe closes, which happens when the demo
	// process ends for any reason, so no worker outlives it.
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start %s: %w", p.name, err)
	}
	p.cmd, p.stdin, p.alive, p.restartAt = cmd, stdin, true, time.Time{}
	p.starts++
	go s.watch(p, cmd)
	return nil
}

// watch waits for the process to exit, then starts it again later.
func (s *supervisor) watch(p *workerProc, cmd *exec.Cmd) {
	err := cmd.Wait()
	s.mu.Lock()
	defer s.mu.Unlock()
	if p.cmd != cmd || s.stopping {
		return
	}
	if p.alive { // it was not killed on purpose
		log.Printf("%s (pid %d) exited: %v", p.name, cmd.Process.Pid, err)
		p.alive = false
	}
	s.restartLater(p)
}

// restartLater starts p again after restartAfter. s.mu must be held.
func (s *supervisor) restartLater(p *workerProc) {
	p.restartAt = time.Now().Add(s.restartAfter)
	old := p.cmd
	time.AfterFunc(s.restartAfter, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.stopping || p.cmd != old || p.alive {
			return
		}
		if err := s.startLocked(p); err != nil {
			log.Print(err)
			s.restartLater(p)
		}
	})
}

// kill ends a worker process at once, with no chance to clean up. It refuses
// to kill the last live worker, so runs keep moving.
func (s *supervisor) kill(name string) (pid int, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var target *workerProc
	alive := 0
	for _, p := range s.procs {
		if p.alive {
			alive++
		}
		if p.name == name {
			target = p
		}
	}
	switch {
	case target == nil:
		return 0, errNoSuchWorker
	case !target.alive:
		return 0, errWorkerDead
	case alive < 2:
		return 0, errLastWorker
	}
	if err := target.cmd.Process.Kill(); err != nil { // SIGKILL / TerminateProcess
		return 0, err
	}
	target.alive = false
	return target.cmd.Process.Pid, nil
}

func (s *supervisor) stopAll() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stopping = true
	for _, p := range s.procs {
		if p.alive {
			p.cmd.Process.Kill()
			p.alive = false
		}
	}
}

type workerView struct {
	Name        string `json:"name"`
	Alive       bool   `json:"alive"`
	PID         int    `json:"pid,omitempty"`
	Starts      int    `json:"starts"`
	RestartInMs int64  `json:"restart_in_ms,omitempty"`
	Leases      int    `json:"leases"` // tasks it holds a live lease on; a dead worker keeps them until they run out
}

func (s *supervisor) snapshot() []workerView {
	s.mu.Lock()
	defer s.mu.Unlock()
	views := make([]workerView, len(s.procs))
	for i, p := range s.procs {
		v := workerView{Name: p.name, Alive: p.alive, Starts: p.starts}
		if p.cmd != nil && p.cmd.Process != nil {
			v.PID = p.cmd.Process.Pid
		}
		if !p.alive && !p.restartAt.IsZero() {
			v.RestartInMs = max(0, time.Until(p.restartAt).Milliseconds())
		}
		views[i] = v
	}
	return views
}

// ---------- HTTP ----------

type demoServer struct {
	db           *waypoint.DB
	c            *waypoint.Client
	sup          *supervisor
	steps        int
	stepMs       int
	maxRunning   int
	restartAfter time.Duration

	mu        sync.Mutex
	lastStart time.Time
	kills     map[string][]killView // by run ID
}

type killView struct {
	Worker string    `json:"worker"`
	PID    int       `json:"pid"`
	Step   int       `json:"step"` // 0 when the worker was between steps
	AtMs   int64     `json:"at_ms"`
	at     time.Time // server clock
}

var runIDPattern = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)

func (s *demoServer) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache")
		w.Write(liveDemoPage)
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		if err := s.db.Pool().Ping(r.Context()); err != nil {
			http.Error(w, "database unreachable", http.StatusServiceUnavailable)
			return
		}
		io.WriteString(w, "ok\n")
	})
	mux.HandleFunc("GET /api/state", s.handleState)
	mux.HandleFunc("POST /api/runs", s.handleStart)
	mux.HandleFunc("POST /api/runs/{id}/kill", s.handleKill)
	mux.HandleFunc("GET /api/runs/{id}/history", s.handleHistory)

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Referrer-Policy", "no-referrer")
		h.Set("Content-Security-Policy", "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; "+
			"connect-src 'self'; img-src 'self' data:; base-uri 'none'; form-action 'none'")
		mux.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, format string, args ...any) {
	writeJSON(w, code, map[string]string{"error": fmt.Sprintf(format, args...)})
}

type stateView struct {
	Workers        []workerView `json:"workers"`
	Running        int          `json:"running"` // runs in progress, from every visitor
	LeaseMs        int64        `json:"lease_ms"`
	RestartAfterMs int64        `json:"restart_after_ms"`
	Run            *runView     `json:"run,omitempty"`
	RunError       string       `json:"run_error,omitempty"`
}

func (s *demoServer) handleState(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	st := stateView{
		Workers:        s.sup.snapshot(),
		LeaseMs:        demo.LiveStepTimeout.Milliseconds(),
		RestartAfterMs: s.restartAfter.Milliseconds(),
	}
	pool := s.db.Pool()
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM workflows WHERE status = 'running' AND type = $1`, liveWorkflowType).Scan(&st.Running); err != nil {
		writeError(w, http.StatusInternalServerError, "database: %v", err)
		return
	}
	rows, err := pool.Query(ctx, `SELECT split_part(lease_owner, '/', 1), count(*) FROM tasks
	                              WHERE lease_expires_at > now() GROUP BY 1`)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "database: %v", err)
		return
	}
	leases := map[string]int{}
	for rows.Next() {
		var name string
		var n int
		if err := rows.Scan(&name, &n); err == nil {
			leases[name] = n
		}
	}
	rows.Close()
	for i := range st.Workers {
		st.Workers[i].Leases = leases[st.Workers[i].Name]
	}

	if id := r.URL.Query().Get("run"); id != "" {
		if !runIDPattern.MatchString(id) {
			st.RunError = "not a valid run ID"
		} else if rv, err := s.runView(ctx, id, st.Workers); errors.Is(err, waypoint.ErrNotFound) {
			st.RunError = "no such run (runs are deleted an hour after they finish)"
		} else if err != nil {
			st.RunError = err.Error()
		} else {
			st.Run = rv
		}
	}
	writeJSON(w, http.StatusOK, st)
}

func (s *demoServer) handleStart(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	s.mu.Lock()
	tooSoon := time.Since(s.lastStart) < 300*time.Millisecond
	if !tooSoon {
		s.lastStart = time.Now()
	}
	s.mu.Unlock()
	if tooSoon {
		writeError(w, http.StatusTooManyRequests, "Another run is starting right now. Try again in a second.")
		return
	}
	var running int
	if err := s.db.Pool().QueryRow(ctx, `SELECT count(*) FROM workflows WHERE status = 'running' AND type = $1`, liveWorkflowType).Scan(&running); err != nil {
		writeError(w, http.StatusInternalServerError, "database: %v", err)
		return
	}
	if running >= s.maxRunning {
		writeError(w, http.StatusTooManyRequests, "%d runs are in progress, the most this demo allows. Try again in a few seconds.", running)
		return
	}
	id := fmt.Sprintf("demo-%s-%06x", time.Now().UTC().Format("150405"), rand.IntN(1<<24))
	if _, err := s.c.StartWorkflow(ctx, id, demo.LiveDemoWorkflow, demo.LiveInput{Steps: s.steps, StepMs: s.stepMs}); err != nil {
		writeError(w, http.StatusInternalServerError, "start: %v", err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]string{"id": id})
}

// handleKill kills the worker process that holds the lease on the run's
// current task.
func (s *demoServer) handleKill(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	id := r.PathValue("id")
	if !runIDPattern.MatchString(id) {
		writeError(w, http.StatusNotFound, "no such run")
		return
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		var status, owner string
		var created time.Time
		var step int
		err := s.db.Pool().QueryRow(ctx, `
			SELECT w.status, w.created_at, coalesce(split_part(t.lease_owner, '/', 1), ''),
			       coalesce((SELECT (e.payload->'args'->>0)::int FROM events e
			                 WHERE e.workflow_id = w.id AND e.seq = t.event_seq AND e.type = 'ActivityScheduled'), 0)
			FROM workflows w
			LEFT JOIN tasks t ON t.workflow_id = w.id AND t.lease_expires_at > now()
			WHERE w.id = $1
			ORDER BY t.kind = 'activity' DESC NULLS LAST
			LIMIT 1`, id).Scan(&status, &created, &owner, &step)
		if errors.Is(err, pgx.ErrNoRows) {
			writeError(w, http.StatusNotFound, "no such run")
			return
		}
		if err != nil {
			writeError(w, http.StatusInternalServerError, "database: %v", err)
			return
		}
		if status != waypoint.StatusRunning {
			writeError(w, http.StatusConflict, "This run has already finished.")
			return
		}
		if owner != "" {
			pid, err := s.sup.kill(owner)
			switch {
			case errors.Is(err, errWorkerDead):
				writeError(w, http.StatusConflict, "%s is already dead. Its lease runs out in a moment, then another worker takes over.", owner)
			case errors.Is(err, errLastWorker):
				writeError(w, http.StatusConflict, "%s is the only live worker right now (another one was just killed). Try again when it is back.", owner)
			case err != nil:
				writeError(w, http.StatusInternalServerError, "kill %s: %v", owner, err)
			default:
				now := time.Now()
				k := killView{Worker: owner, PID: pid, Step: step, AtMs: now.Sub(created).Milliseconds(), at: now}
				s.mu.Lock()
				s.kills[id] = append(s.kills[id], k)
				s.mu.Unlock()
				log.Printf("killed %s (pid %d) during step %d of %s", owner, pid, step, id)
				writeJSON(w, http.StatusOK, k)
			}
			return
		}
		// Between two tasks for a moment: try again shortly.
		if time.Now().After(deadline) {
			writeError(w, http.StatusConflict, "No worker is holding this run right now. Try again.")
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (s *demoServer) handleHistory(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !runIDPattern.MatchString(id) {
		writeError(w, http.StatusNotFound, "no such run")
		return
	}
	info, err := s.c.Describe(r.Context(), id)
	if errors.Is(err, waypoint.ErrNotFound) {
		writeError(w, http.StatusNotFound, "no such run")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "%v", err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	enc.Encode(info)
}

// ---------- one run, as the page shows it ----------

type runView struct {
	ID        string      `json:"id"`
	Status    string      `json:"status"`
	Error     string      `json:"error,omitempty"`
	ElapsedMs int64       `json:"elapsed_ms"`
	Steps     []stepView  `json:"steps"`
	Events    []eventView `json:"events"`
	Kills     []killView  `json:"kills"`
	Checks    []checkView `json:"checks,omitempty"`
}

type stepView struct {
	Step        int    `json:"step"`
	State       string `json:"state"` // pending, queued, running, retrying, done, failed
	Worker      string `json:"worker,omitempty"`
	PID         int    `json:"pid,omitempty"`
	OwnerAlive  bool   `json:"owner_alive,omitempty"`
	LeaseLeftMs int64  `json:"lease_left_ms,omitempty"`
	Attempts    int    `json:"attempts,omitempty"`
	Executions  int    `json:"executions"` // times its side effect really ran
	seq         int
}

type eventView struct {
	Seq      int    `json:"seq"`
	Type     string `json:"type"`
	AtMs     int64  `json:"at_ms"`
	Step     int    `json:"step,omitempty"`
	Worker   string `json:"worker,omitempty"`
	PID      int    `json:"pid,omitempty"`
	Attempts int    `json:"attempts,omitempty"`
	at       time.Time
}

type checkView struct {
	Level string `json:"level"` // pass, fail or info
	Text  string `json:"text"`
}

func (s *demoServer) runView(ctx context.Context, id string, workers []workerView) (*runView, error) {
	info, err := s.c.Describe(ctx, id)
	if err != nil {
		return nil, err
	}
	if info.Type != liveWorkflowType {
		return nil, fmt.Errorf("run %s is a %s run, not a live demo run", id, info.Type)
	}
	var input []demo.LiveInput
	if err := json.Unmarshal(info.Input, &input); err != nil || len(input) != 1 || input[0].Steps < 1 || input[0].Steps > 50 {
		return nil, fmt.Errorf("run %s has unexpected input", id)
	}
	n := input[0].Steps
	now := time.Now()
	end := now
	if info.Status != waypoint.StatusRunning {
		end = info.UpdatedAt
	}
	rv := &runView{ID: info.ID, Status: info.Status, Error: info.Error, ElapsedMs: end.Sub(info.CreatedAt).Milliseconds()}
	rv.Steps = make([]stepView, n)
	for i := range rv.Steps {
		rv.Steps[i] = stepView{Step: i + 1, State: "pending"}
	}
	stepOf := map[int]int{} // ActivityScheduled seq -> step
	completions := map[int]int{}

	for _, ev := range info.Events {
		e := eventView{Seq: ev.Seq, Type: ev.Type, AtMs: ev.CreatedAt.Sub(info.CreatedAt).Milliseconds(), at: ev.CreatedAt}
		switch ev.Type {
		case waypoint.EventActivityScheduled:
			var p struct {
				Args []int `json:"args"`
			}
			if json.Unmarshal(ev.Payload, &p) == nil && len(p.Args) > 0 && p.Args[0] >= 1 && p.Args[0] <= n {
				stepOf[ev.Seq] = p.Args[0]
				e.Step = p.Args[0]
				rv.Steps[e.Step-1].State = "queued"
				rv.Steps[e.Step-1].seq = ev.Seq
			}
		case waypoint.EventActivityCompleted, waypoint.EventActivityFailed:
			var p struct {
				ScheduledSeq int             `json:"scheduled_seq"`
				Result       demo.StepReport `json:"result"`
				Attempts     int             `json:"attempts"`
			}
			if json.Unmarshal(ev.Payload, &p) == nil {
				if step, ok := stepOf[p.ScheduledSeq]; ok {
					st := &rv.Steps[step-1]
					e.Step, e.Attempts = step, p.Attempts
					st.Attempts = p.Attempts
					st.State = "failed"
					if ev.Type == waypoint.EventActivityCompleted {
						completions[step]++
						st.State, st.Worker, st.PID = "done", p.Result.Worker, p.Result.PID
						e.Worker, e.PID = p.Result.Worker, p.Result.PID
					}
				}
			}
		}
		rv.Events = append(rv.Events, e)
	}

	alive := map[string]bool{}
	for _, wv := range workers {
		alive[wv.Name] = wv.Alive
	}
	for _, t := range info.Tasks {
		step, ok := stepOf[t.EventSeq]
		if t.Kind != "activity" || !ok {
			continue
		}
		st := &rv.Steps[step-1]
		st.Attempts = t.Attempt
		switch {
		case t.LeaseExpiresAt != nil && t.LeaseExpiresAt.After(now):
			st.State = "running"
			st.Worker = strings.SplitN(t.LeaseOwner, "/", 2)[0]
			st.OwnerAlive = alive[st.Worker]
			st.LeaseLeftMs = t.LeaseExpiresAt.Sub(now).Milliseconds()
		case t.VisibleAt.After(now):
			st.State = "retrying"
		default:
			st.State = "queued"
		}
	}

	// How often each step's side effect really ran.
	keys := make([]string, 0, n)
	for _, st := range rv.Steps {
		if st.seq > 0 {
			keys = append(keys, fmt.Sprintf("%s/%d", id, st.seq))
		}
	}
	rows, err := s.db.Pool().Query(ctx, `SELECT key, executions FROM side_effects WHERE key = ANY($1)`, keys)
	if err != nil {
		return nil, err
	}
	execs := map[string]int{}
	for rows.Next() {
		var k string
		var c int
		if err := rows.Scan(&k, &c); err == nil {
			execs[k] = c
		}
	}
	rows.Close()
	for i := range rv.Steps {
		if rv.Steps[i].seq > 0 {
			rv.Steps[i].Executions = execs[fmt.Sprintf("%s/%d", id, rv.Steps[i].seq)]
		}
	}

	s.mu.Lock()
	rv.Kills = append([]killView{}, s.kills[id]...)
	s.mu.Unlock()

	if info.Status == waypoint.StatusCompleted {
		var result []demo.StepReport
		json.Unmarshal(info.Result, &result)
		rv.Checks = checksFor(rv, result, completions)
	}
	return rv, nil
}

// checksFor checks a finished run the way the crash test does.
func checksFor(rv *runView, result []demo.StepReport, completions map[int]int) []checkView {
	n := len(rv.Steps)
	var checks []checkView
	add := func(ok bool, format string, args ...any) {
		level := "pass"
		if !ok {
			level = "fail"
		}
		checks = append(checks, checkView{Level: level, Text: fmt.Sprintf(format, args...)})
	}

	once := 0
	for step := 1; step <= n; step++ {
		if completions[step] == 1 {
			once++
		}
	}
	add(once == n, "%d of %d steps completed, each recorded exactly once in the history", once, n)

	inOrder := len(result) == n
	for i, r := range result {
		if r.Step != i+1 {
			inOrder = false
		}
	}
	add(inOrder, "The result lists steps 1 to %d in order", n)

	effects, executions := 0, 0
	var repeated []string
	for _, st := range rv.Steps {
		if st.Executions > 0 {
			effects++
		}
		executions += st.Executions
		if st.Executions > 1 {
			repeated = append(repeated, fmt.Sprint(st.Step))
		}
	}
	add(effects == n, "%d of %d steps did their side effect", effects, n)

	for _, k := range rv.Kills {
		// A killed process can write nothing more. Every step completed after
		// the kill must have been run by another process.
		late := 0
		for _, e := range rv.Events {
			if e.Type == waypoint.EventActivityCompleted && e.PID == k.PID && e.at.After(k.at) {
				late++
			}
		}
		what := "between two steps"
		if k.Step > 0 {
			what = fmt.Sprintf("during step %d", k.Step)
			if st := rv.Steps[k.Step-1]; st.PID != 0 && st.PID != k.PID {
				what += fmt.Sprintf("; %s (pid %d) finished step %d on attempt %d", st.Worker, st.PID, k.Step, st.Attempts)
			}
		}
		add(late == 0, "%s (pid %d) was killed %s", k.Worker, k.PID, what)
	}

	if len(repeated) > 0 {
		checks = append(checks, checkView{Level: "info", Text: fmt.Sprintf(
			"Step %s did its side effect twice: the killed worker finished the work but died before saving the result. "+
				"Activities run at least once; the step's idempotency key lets the outside system ignore the repeat.",
			strings.Join(repeated, ", "))})
	} else if len(rv.Kills) > 0 {
		checks = append(checks, checkView{Level: "info", Text: fmt.Sprintf(
			"%d side effects for %d steps: the kill landed before the step did its work, so nothing ran twice.", executions, n)})
	}
	return checks
}

// ---------- housekeeping ----------

// janitor deletes runs that have not changed for keep, so a public demo
// does not fill its database.
func (s *demoServer) janitor(ctx context.Context, keep time.Duration) {
	t := time.NewTicker(time.Minute)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		ids, err := deleteOldRuns(ctx, s.db, keep)
		if err != nil {
			log.Printf("janitor: %v", err)
			continue
		}
		s.mu.Lock()
		for _, id := range ids {
			delete(s.kills, id)
		}
		s.mu.Unlock()
	}
}

func deleteOldRuns(ctx context.Context, db *waypoint.DB, keep time.Duration) ([]string, error) {
	tx, err := db.Pool().Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	// Only live demo runs: runs started from the CLI on the same database are kept.
	rows, err := tx.Query(ctx, `SELECT id FROM workflows WHERE type = $1 AND updated_at < now() - make_interval(secs => $2)
	                            FOR UPDATE SKIP LOCKED LIMIT 500`, liveWorkflowType, keep.Seconds())
	if err != nil {
		return nil, err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil || len(ids) == 0 {
		return nil, err
	}
	for _, q := range []string{
		`DELETE FROM tasks WHERE workflow_id = ANY($1)`,
		`DELETE FROM events WHERE workflow_id = ANY($1)`,
		`DELETE FROM side_effects WHERE split_part(key, '/', 1) = ANY($1)`,
		`DELETE FROM workflows WHERE id = ANY($1)`,
	} {
		if _, err := tx.Exec(ctx, q, ids); err != nil {
			return nil, err
		}
	}
	return ids, tx.Commit(ctx)
}

// ---------- self-test ----------

// selfTest does what a visitor does: start a run, kill the worker running
// it during step 3, and wait for the run to finish. It fails unless every
// check passes.
func selfTest(ctx context.Context, base string) error {
	client := &http.Client{Timeout: 90 * time.Second} // a free host may need a minute to wake up
	call := func(method, path string, out any) (int, error) {
		req, err := http.NewRequestWithContext(ctx, method, base+path, nil)
		if err != nil {
			return 0, err
		}
		resp, err := client.Do(req)
		if err != nil {
			return 0, err
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			return resp.StatusCode, err
		}
		if out != nil && strings.HasPrefix(resp.Header.Get("Content-Type"), "application/json") {
			if err := json.Unmarshal(body, out); err != nil {
				return resp.StatusCode, err
			}
		}
		if resp.StatusCode >= 400 {
			return resp.StatusCode, fmt.Errorf("%s %s: %d %s", method, path, resp.StatusCode, bytes.TrimSpace(body))
		}
		return resp.StatusCode, nil
	}

	if _, err := call("GET", "/", nil); err != nil {
		return err
	}
	var started struct{ ID string }
	if _, err := call("POST", "/api/runs", &started); err != nil {
		return err
	}
	fmt.Printf("selftest: started %s; killing its worker during step 3\n", started.ID)

	deadline := time.Now().Add(2 * time.Minute)
	var st stateView
	var kills []killView
	killed := false
	for {
		if time.Now().After(deadline) {
			return errors.New("selftest: the run did not finish within 2 minutes")
		}
		st = stateView{}
		if _, err := call("GET", "/api/state?run="+started.ID, &st); err != nil {
			return err
		}
		if st.Run == nil {
			return fmt.Errorf("selftest: %s", st.RunError)
		}
		if !killed && len(st.Run.Steps) >= 3 && st.Run.Steps[2].State == "running" && st.Run.Steps[2].OwnerAlive {
			var k killView
			if code, err := call("POST", "/api/runs/"+started.ID+"/kill", &k); err == nil {
				killed = true
				kills = append(kills, k)
			} else if code != http.StatusConflict {
				return err
			}
		}
		if st.Run.Status != waypoint.StatusRunning {
			break
		}
		time.Sleep(150 * time.Millisecond)
	}

	rv := st.Run
	for _, e := range rv.Events {
		for len(kills) > 0 && kills[0].AtMs <= e.AtMs {
			k := kills[0]
			kills = kills[1:]
			fmt.Printf("  %6.1fs  killed %s (pid %d) during step %d\n", float64(k.AtMs)/1000, k.Worker, k.PID, k.Step)
		}
		if e.Type == waypoint.EventActivityCompleted {
			fmt.Printf("  %6.1fs  step %d done by %s (pid %d), attempt %d\n", float64(e.AtMs)/1000, e.Step, e.Worker, e.PID, e.Attempts)
		}
	}
	fmt.Printf("  run %s in %.1fs\n\n", rv.Status, float64(rv.ElapsedMs)/1000)
	failed := rv.Status != waypoint.StatusCompleted || !killed
	for _, c := range rv.Checks {
		mark := map[string]string{"pass": "ok  ", "fail": "FAIL", "info": "info"}[c.Level]
		fmt.Printf("  [%s] %s\n", mark, c.Text)
		if c.Level == "fail" {
			failed = true
		}
	}
	if !killed {
		fmt.Println("  [FAIL] no worker was killed")
	}
	if failed {
		fmt.Println("\nFAIL")
		return errors.New("selftest failed")
	}
	fmt.Println("\nPASS")
	return nil
}
