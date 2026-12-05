package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"html/template"
	"log"
	"net/http"
	"time"

	"github.com/an2743055-coder/waypoint"
)

func runServer(args []string) error {
	fs := flag.NewFlagSet("server", flag.ExitOnError)
	url := dbFlag(fs)
	addr := fs.String("addr", "localhost:8080", "listen address")
	fs.Parse(args)

	db, err := waypoint.Open(context.Background(), *url)
	if err != nil {
		return err
	}
	defer db.Close()
	c := waypoint.NewClient(db)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		runs, err := c.ListRuns(r.Context(), 100)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		render(w, "list", map[string]any{"Runs": runs})
	})
	mux.HandleFunc("GET /runs/{id}", func(w http.ResponseWriter, r *http.Request) {
		info, err := c.Describe(r.Context(), r.PathValue("id"))
		if errors.Is(err, waypoint.ErrNotFound) {
			http.NotFound(w, r)
			return
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		render(w, "run", info)
	})

	log.Printf("history page on http://%s", *addr)
	return http.ListenAndServe(*addr, mux)
}

func render(w http.ResponseWriter, name string, data any) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := pages.ExecuteTemplate(w, name, data); err != nil {
		log.Print(err)
	}
}

var pages = template.Must(template.New("").Funcs(template.FuncMap{
	"since": func(start, t time.Time) string { return fmt.Sprintf("+%.3fs", t.Sub(start).Seconds()) },
	"clock": func(t time.Time) string { return t.Local().Format("15:04:05") },
	"str":   func(b []byte) string { return string(b) },
}).Parse(`
{{define "head"}}<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Waypoint</title>
<style>
  :root { color-scheme: light dark; --line: #8884; --muted: #888; }
  body { font: 14px/1.5 system-ui, sans-serif; max-width: 1100px; margin: 2rem auto; padding: 0 1rem; }
  h1 { font-size: 1.3rem; margin: 0 0 1rem; } h1 a { color: inherit; text-decoration: none; }
  h2 { font-size: 1rem; margin: 2rem 0 .5rem; }
  table { border-collapse: collapse; width: 100%; }
  th, td { text-align: left; padding: .35rem .6rem; border-bottom: 1px solid var(--line); vertical-align: top; }
  th { font-weight: 600; color: var(--muted); font-size: 12px; text-transform: uppercase; letter-spacing: .03em; }
  code, td.mono { font: 12px/1.45 ui-monospace, Consolas, monospace; word-break: break-all; }
  .running { color: #b7791f; } .completed { color: #2f855a; } .failed { color: #c53030; }
  .meta td:first-child { color: var(--muted); width: 7rem; }
  .muted { color: var(--muted); }
</style>{{end}}

{{define "list"}}{{template "head"}}<meta http-equiv="refresh" content="3"></head><body>
<h1><a href="/">Waypoint</a> <span class="muted">runs</span></h1>
<table><tr><th>Run</th><th>Type</th><th>Status</th><th>Updated</th></tr>
{{range .Runs}}<tr><td><a href="/runs/{{.ID}}">{{.ID}}</a></td><td>{{.Type}}</td>
<td class="{{.Status}}">{{.Status}}</td><td>{{clock .UpdatedAt}}</td></tr>
{{else}}<tr><td colspan="4" class="muted">No runs yet. Start one with: waypoint start -workflow order</td></tr>{{end}}
</table></body></html>{{end}}

{{define "run"}}{{template "head"}}{{if eq .Status "running"}}<meta http-equiv="refresh" content="2">{{end}}</head><body>
<h1><a href="/">Waypoint</a> <span class="muted">/</span> {{.ID}}</h1>
<table class="meta">
<tr><td>Type</td><td>{{.Type}}</td></tr>
<tr><td>Status</td><td class="{{.Status}}">{{.Status}}</td></tr>
<tr><td>Input</td><td class="mono">{{str .Input}}</td></tr>
{{if .Result}}<tr><td>Result</td><td class="mono">{{str .Result}}</td></tr>{{end}}
{{if .Error}}<tr><td>Error</td><td class="mono failed">{{.Error}}</td></tr>{{end}}
</table>
<h2>History</h2>
<table><tr><th>#</th><th>Time</th><th>Event</th><th>Payload</th></tr>
{{$start := .CreatedAt}}{{range .Events}}<tr><td>{{.Seq}}</td><td class="mono">{{since $start .CreatedAt}}</td>
<td>{{.Type}}</td><td class="mono">{{str .Payload}}</td></tr>{{end}}
</table>
{{if .Tasks}}<h2>Pending tasks</h2>
<table><tr><th>Kind</th><th>For event</th><th>Attempt</th><th>Ready at</th><th>Leased by</th><th>Last error</th></tr>
{{range .Tasks}}<tr><td>{{.Kind}} {{.ActivityName}}</td><td>{{.EventSeq}}</td><td>{{.Attempt}}</td>
<td>{{clock .VisibleAt}}</td><td class="mono">{{.LeaseOwner}}</td><td class="mono">{{.LastError}}</td></tr>{{end}}
</table>{{end}}
</body></html>{{end}}
`))
