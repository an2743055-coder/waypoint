package demo

// LinkCheckWorkflow is a real job for the laptop: it checks every link in
// your resume and your website, one at a time, and writes a report.
//
// It pauses 2 seconds between links (a durable ctx.Sleep, so it is polite to
// the sites and gives you time to kill the worker). Kill the worker in the
// middle, start it again, and the run carries on from the next unchecked
// link: links already checked are not fetched again.

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/an2743055-coder/waypoint"
)

// LinkResult is the outcome of checking one link.
type LinkResult struct {
	URL    string `json:"url"`
	Status int    `json:"status,omitempty"`
	OK     bool   `json:"ok"`
	Note   string `json:"note,omitempty"`
	Ms     int64  `json:"ms"`
}

// LinkReport is the result of LinkCheckWorkflow.
type LinkReport struct {
	Sources    []string     `json:"sources"`
	Checked    int          `json:"checked"`
	Problems   int          `json:"problems"`
	Results    []LinkResult `json:"results"`
	ReportFile string       `json:"report_file"`
}

// LinkCheckWorkflow collects the links from each source (a web page URL or a
// local HTML file), checks them one by one, and writes a Markdown report.
func LinkCheckWorkflow(ctx waypoint.Context, sources []string) (LinkReport, error) {
	report := LinkReport{Sources: sources}

	var links []string
	seen := map[string]bool{}
	for _, src := range sources {
		var found []string
		if err := ctx.ExecuteActivity(CollectLinks, src).Get(&found); err != nil {
			return report, err
		}
		for _, l := range found {
			if !seen[l] {
				seen[l] = true
				links = append(links, l)
			}
		}
	}

	for i, link := range links {
		if i > 0 {
			ctx.Sleep(2 * time.Second)
		}
		var r LinkResult
		if err := ctx.ExecuteActivity(CheckLink, link).Get(&r); err != nil {
			// Still failing after its retries: record it as a problem, keep going.
			r = LinkResult{URL: link, Note: err.Error()}
		}
		report.Results = append(report.Results, r)
		report.Checked++
		if !r.OK {
			report.Problems++
		}
	}

	if err := ctx.ExecuteActivity(WriteLinkReport, ctx.WorkflowID(), report).Get(&report.ReportFile); err != nil {
		return report, err
	}
	return report, nil
}

var (
	hrefPattern = regexp.MustCompile(`href="(https?://[^"]+)"`)
	// Links that are not pages (font servers), so checking them means nothing.
	skipHosts = map[string]bool{"fonts.googleapis.com": true, "fonts.gstatic.com": true}
	// A small, plain client; the activity's context sets the deadline.
	httpClient = &http.Client{Timeout: 20 * time.Second}
)

const userAgent = "Mozilla/5.0 (compatible; waypoint-linkcheck/1.0)"

// CollectLinks returns the http(s) links in a web page or a local HTML file.
func CollectLinks(ctx context.Context, source string) ([]string, error) {
	var html []byte
	if strings.HasPrefix(source, "http://") || strings.HasPrefix(source, "https://") {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, source, nil)
		if err != nil {
			return nil, waypoint.NonRetryable(err)
		}
		req.Header.Set("User-Agent", userAgent)
		resp, err := httpClient.Do(req)
		if err != nil {
			return nil, err // network trouble: retry
		}
		defer resp.Body.Close()
		if resp.StatusCode >= 400 {
			return nil, fmt.Errorf("fetch %s: HTTP %d", source, resp.StatusCode)
		}
		if html, err = io.ReadAll(io.LimitReader(resp.Body, 4<<20)); err != nil {
			return nil, err
		}
	} else {
		var err error
		if html, err = os.ReadFile(source); err != nil {
			return nil, waypoint.NonRetryable(err) // a missing file will not appear by retrying
		}
	}

	var links []string
	seen := map[string]bool{}
	for _, m := range hrefPattern.FindAllSubmatch(html, -1) {
		link := string(m[1])
		u, err := url.Parse(link)
		if err != nil || skipHosts[u.Host] || seen[link] {
			continue
		}
		seen[link] = true
		links = append(links, link)
	}
	return links, nil
}

// CheckLink opens one link and reports whether it works.
func CheckLink(ctx context.Context, link string) (LinkResult, error) {
	start := time.Now()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, link, nil)
	if err != nil {
		return LinkResult{URL: link, Note: "bad URL: " + err.Error()}, nil
	}
	req.Header.Set("User-Agent", userAgent)
	resp, err := httpClient.Do(req)
	if err != nil {
		return LinkResult{}, err // DNS, timeout, connection reset: retry
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))

	r := LinkResult{URL: link, Status: resp.StatusCode, Ms: time.Since(start).Milliseconds()}
	switch code := resp.StatusCode; {
	case code < 400:
		r.OK = true
	case code == 999:
		r.OK = true
		r.Note = "LinkedIn blocks automated checks; open it by hand once"
	case code == 429 || code >= 500:
		return LinkResult{}, fmt.Errorf("HTTP %d from %s", code, link) // the site is busy: retry
	default:
		r.Note = fmt.Sprintf("HTTP %d", code)
	}
	return r, nil
}

// WriteLinkReport saves the report as Markdown in linkcheck-reports/ and
// returns the file's path. Writing the same report twice gives the same file,
// so a repeat after a crash does no harm.
func WriteLinkReport(ctx context.Context, runID string, r LinkReport) (string, error) {
	if err := os.MkdirAll("linkcheck-reports", 0o755); err != nil {
		return "", err
	}
	name := regexp.MustCompile(`[^A-Za-z0-9._-]+`).ReplaceAllString(runID, "_") + ".md"
	path, err := filepath.Abs(filepath.Join("linkcheck-reports", name))
	if err != nil {
		return "", err
	}

	var b strings.Builder
	fmt.Fprintf(&b, "# Link check: %s\n\n", runID)
	for _, s := range r.Sources {
		fmt.Fprintf(&b, "- source: `%s`\n", s)
	}
	fmt.Fprintf(&b, "\n**%d links checked, %d problem(s).**\n\n| | Link | Status | Time | Note |\n|---|---|---|---|---|\n", r.Checked, r.Problems)
	for _, l := range r.Results {
		mark := "✅"
		if !l.OK {
			mark = "❌"
		} else if l.Note != "" {
			mark = "⚠️"
		}
		status := "-"
		if l.Status > 0 {
			status = fmt.Sprint(l.Status)
		}
		fmt.Fprintf(&b, "| %s | %s | %s | %d ms | %s |\n", mark, l.URL, status, l.Ms, l.Note)
	}
	if err := os.WriteFile(path, []byte(b.String()), 0o644); err != nil {
		return "", err
	}
	return path, nil
}
