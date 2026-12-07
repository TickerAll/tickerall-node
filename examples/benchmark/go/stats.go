package main

import (
	"encoding/csv"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// row is one result line: latency stats in ms over the samples.
type row struct {
	Measurement string   `json:"measurement"`
	Call        string   `json:"call"`
	Transport   string   `json:"transport"`
	N           int      `json:"n"`
	Errors      int      `json:"errors"`
	MinMs       *float64 `json:"min_ms"`
	P50Ms       *float64 `json:"p50_ms"`
	P90Ms       *float64 `json:"p90_ms"`
	P99Ms       *float64 `json:"p99_ms"`
	MaxMs       *float64 `json:"max_ms"`
	MeanMs      *float64 `json:"mean_ms"`
	PerS        *float64 `json:"per_s"` // completed calls (or ticks) per second; nil = not measured
	Note        string   `json:"note"`
}

// percentile interpolates linearly between the closest ranks of sorted samples.
func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 1 {
		return sorted[0]
	}
	k := float64(len(sorted)-1) * p / 100
	lo := int(k)
	hi := min(lo+1, len(sorted)-1)
	return sorted[lo] + (sorted[hi]-sorted[lo])*(k-float64(lo))
}

// ptr rounds to 3 decimals (microsecond resolution for ms values).
func ptr(v float64) *float64 {
	r := math.Round(v*1000) / 1000
	return &r
}

// perSecond rounds a rate to 2 decimals.
func perSecond(v float64) *float64 {
	r := math.Round(v*100) / 100
	return &r
}

func summarize(measurement, call, transport string, samples []float64, errors int, perS *float64, note string) row {
	r := row{Measurement: measurement, Call: call, Transport: transport, N: len(samples), Errors: errors, PerS: perS, Note: note}
	if len(samples) == 0 {
		return r
	}
	s := append([]float64(nil), samples...)
	sort.Float64s(s)
	sum := 0.0
	for _, v := range s {
		sum += v
	}
	r.MinMs, r.P50Ms, r.P90Ms = ptr(s[0]), ptr(percentile(s, 50)), ptr(percentile(s, 90))
	r.P99Ms, r.MaxMs, r.MeanMs = ptr(percentile(s, 99)), ptr(s[len(s)-1]), ptr(sum/float64(len(s)))
	return r
}

// pacer spaces calls at most rate per second over all workers (0 = no cap).
type pacer struct {
	mu       sync.Mutex
	interval time.Duration
	next     time.Time
}

func newPacer(rate float64) *pacer {
	p := &pacer{next: time.Now()}
	if rate > 0 {
		p.interval = time.Duration(float64(time.Second) / rate)
	}
	return p
}

// wait waits for the next slot. It returns false if Ctrl-C or SIGTERM came first: the wait
// ends at once, however low the rate.
func (p *pacer) wait() bool {
	if p.interval == 0 {
		return runCtx.Err() == nil
	}
	p.mu.Lock()
	slot := p.next
	if now := time.Now(); now.After(slot) {
		slot = now
	}
	p.next = slot.Add(p.interval)
	p.mu.Unlock()
	t := time.NewTimer(time.Until(slot))
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-runCtx.Done():
		return false
	}
}

// errExhausted stops a measurement: the session's history allowance is used up.
type errExhausted struct{ msg string }

func (e errExhausted) Error() string { return e.msg }

// measure runs fn warmup times (not counted), then iterations times on concurrency goroutines,
// paced at rate/s. Latency is timed around fn alone (time.Since uses the monotonic clock).
func measure(measurement, call, transport string, fn func() error, iterations, warmup, concurrency int, rate float64) row {
	if runCtx.Err() != nil {
		return summarize(measurement, call, transport, nil, 0, nil, "not run: stopped")
	}
	p := newPacer(rate)
	for i := 0; i < warmup && p.wait(); i++ {
		if err := fn(); err != nil {
			if ex, ok := err.(errExhausted); ok {
				return summarize(measurement, call, transport, nil, 1, nil, "stopped: "+ex.msg)
			}
		}
	}
	var (
		mu       sync.Mutex
		samples  = make([]float64, 0, iterations)
		errors   int
		firstErr string
		note     string
		left     = iterations
		stopped  bool
		wg       sync.WaitGroup
	)
	take := func() bool {
		mu.Lock()
		defer mu.Unlock()
		if stopped || left == 0 || runCtx.Err() != nil {
			return false
		}
		left--
		return true
	}
	started := time.Now()
	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for take() {
				if !p.wait() {
					return
				}
				t0 := time.Now()
				err := fn()
				ms := float64(time.Since(t0).Nanoseconds()) / 1e6
				mu.Lock()
				switch e := err.(type) {
				case nil:
					samples = append(samples, ms)
				case errExhausted:
					errors++
					note, stopped = "stopped: "+e.msg, true
				default:
					errors++
					if firstErr == "" {
						firstErr = describe(err)
					}
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(started).Seconds()
	if firstErr != "" && note == "" {
		note = "first error: " + firstErr
	}
	var perS *float64
	if elapsed > 0 {
		perS = perSecond(float64(len(samples)) / elapsed)
	}
	return summarize(measurement, call, transport, samples, errors, perS, note)
}

// ---- output -------------------------------------------------------------------------------

func cell(v *float64, width, digits int) string {
	if v == nil {
		return fmt.Sprintf("%*s", width, "-")
	}
	return fmt.Sprintf("%*.*f", width, digits, *v)
}

func printTable(title string, rows []row) {
	fmt.Printf("\n%s\n", title)
	w := 6
	for _, r := range rows {
		w = max(w, len(r.Call)+2)
	}
	fmt.Printf("%-*s%-11s%6s%5s%9s%9s%9s%9s%9s%9s%9s\n", w, "call", "transport", "n", "err",
		"min", "p50", "p90", "p99", "max", "mean", "per s")
	for _, r := range rows {
		fmt.Printf("%-*s%-11s%6d%5d%s%s%s%s%s%s%s\n", w, r.Call, r.Transport, r.N, r.Errors,
			cell(r.MinMs, 9, 2), cell(r.P50Ms, 9, 2), cell(r.P90Ms, 9, 2), cell(r.P99Ms, 9, 2),
			cell(r.MaxMs, 9, 2), cell(r.MeanMs, 9, 2), cell(r.PerS, 9, 1))
		if r.Note != "" {
			fmt.Printf("  %s\n", r.Note)
		}
	}
	fmt.Println("(milliseconds; per s = completed calls or ticks per second)")
}

// writeOut writes the rows and the environment as JSON, or CSV when the path ends in .csv.
func writeOut(path string, environment map[string]any, rows []row, extra map[string]any) error {
	stamp := time.Now().UTC().Format(time.RFC3339)
	if strings.HasSuffix(path, ".csv") {
		f, err := os.Create(path)
		if err != nil {
			return err
		}
		defer f.Close()
		w := csv.NewWriter(f)
		envCols := []string{"client", "node_version", "grpc_tls", "http_tls", "concurrency", "iterations", "rate"}
		header := []string{"timestamp", "measurement", "call", "transport", "n", "errors", "min_ms", "p50_ms",
			"p90_ms", "p99_ms", "max_ms", "mean_ms", "per_s", "note"}
		w.Write(append(header, envCols...))
		num := func(v *float64) string {
			if v == nil {
				return ""
			}
			return strconv.FormatFloat(*v, 'f', -1, 64)
		}
		for _, r := range rows {
			line := []string{stamp, r.Measurement, r.Call, r.Transport, fmt.Sprint(r.N), fmt.Sprint(r.Errors),
				num(r.MinMs), num(r.P50Ms), num(r.P90Ms), num(r.P99Ms), num(r.MaxMs), num(r.MeanMs), num(r.PerS), r.Note}
			for _, c := range envCols {
				line = append(line, fmt.Sprint(environment[c]))
			}
			w.Write(line)
		}
		w.Flush()
		return w.Error()
	}
	out := map[string]any{"timestamp": stamp, "environment": environment, "results": rows}
	for k, v := range extra {
		out[k] = v
	}
	b, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(b, '\n'), 0o644)
}
