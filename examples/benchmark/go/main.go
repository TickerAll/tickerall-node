// TickerAll Node benchmark (Go, gRPC).
//
// Measures the latency in milliseconds of unary calls, live tick delivery, opening a session
// and (demo accounts only, opt-in) trades. BENCH picks the measurements:
//
//	BENCH=unary,ticks go run .
//
// See README.md in this folder for what each number means and what affects it.
package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	pb "tickerall-node-quickstart/gen/tickerall/node/v1"
)

func env(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	if fallback == "" {
		log.Fatalf("%s is required", name)
	}
	return fallback
}

// num reads a numeric setting and refuses one that is not a number or is below lo.
func num(name, fallback string, lo float64) float64 {
	v, err := strconv.ParseFloat(env(name, fallback), 64)
	if err != nil {
		log.Fatalf("%s must be a number", name)
	}
	if v < lo {
		log.Fatalf("%s must be at least %g", name, lo)
	}
	return v
}

// whole reads a whole-number setting (at least lo), capped at hi.
func whole(name, fallback string, lo, hi uint64) uint64 {
	v, err := strconv.ParseUint(env(name, fallback), 10, 64)
	if err != nil || v < lo {
		log.Fatalf("%s must be a whole number, at least %d", name, lo)
	}
	return min(v, hi)
}

var (
	apiURL     = strings.TrimRight(env("TICKERALL_API_URL", "https://api.tickerall.com"), "/")
	apiKey     = env("TICKERALL_API_KEY", "")
	nodeAddr   = env("NODE_GRPC_ADDR", "127.0.0.1:8081")
	nodeURL    = strings.TrimRight(env("NODE_URL", "http://127.0.0.1:8080"), "/")
	nodeCA     = os.Getenv("NODE_GRPC_CA")
	login      = whole("MT5_LOGIN", "", 1, math.MaxUint64)
	password   = env("MT5_PASSWORD", "")
	server     = env("MT5_SERVER", "")
	host       = os.Getenv("MT5_HOST") // optional: pin one trade server
	port       = whole("MT5_PORT", "443", 1, 65535)
	symbol     = env("SYMBOL", "EURUSD")
	symbols    = splitList(env("SYMBOLS", symbol))
	grantTTL   = max(60, int(whole("GRANT_TTL_SECONDS", "300", 0, 300))) // grants live 60 to 300 s
	accountRef = fmt.Sprintf("%s/%d", strings.ToLower(server), login)

	bench            = splitList(env("BENCH", "unary,ticks"))
	iterations       = int(whole("BENCH_ITERATIONS", "200", 0, math.MaxInt32))
	warmup           = int(whole("BENCH_WARMUP", "20", 0, math.MaxInt32))
	concurrency      = int(whole("BENCH_CONCURRENCY", "1", 1, 10000))
	rate             = num("BENCH_RATE", "50", 0) // calls per second over all workers; 0 = no cap
	seconds          = num("BENCH_SECONDS", "30", 0)
	candlesSet       = os.Getenv("BENCH_CANDLE_ITERATIONS") != "" // also run them on a reused session
	candleIterations = int(whole("BENCH_CANDLE_ITERATIONS", "10", 0, 40))
	trades           = int(whole("BENCH_TRADES", "0", 0, 20)) // 0 = no trades
	volume           = num("BENCH_VOLUME", "0.01", 0)
	keepSession      = os.Getenv("BENCH_KEEP_SESSION") == "1"
	outPath          = os.Getenv("BENCH_OUT")
	trading          = has("trade") && trades > 0
)

// GetCandles reads history from the broker, and a session has a limited history allowance
// (HISTORY_BUDGET_EXHAUSTED), so candles get a few slow calls of their own.
const (
	candleTimeframe = "M1"
	candleHours     = 0.5
	candleRate      = 2.0
	// The node serves at most 4 Health.Check calls in flight per connection.
	healthMaxConcurrency = 4
)

// runCtx ends on Ctrl-C or SIGTERM; measurements stop, cleanup still runs.
var runCtx context.Context

func splitList(v string) []string {
	var out []string
	for _, s := range strings.Split(v, ",") {
		if s = strings.TrimSpace(s); s != "" {
			out = append(out, s)
		}
	}
	return out
}

func has(m string) bool { return slices.Contains(bench, m) }

func describe(err error) string {
	s := status.Convert(err)
	if code := errorCode(err, nil); code != "" {
		return fmt.Sprintf("%s %s", s.Code(), code)
	}
	return fmt.Sprintf("%s %s", s.Code(), s.Message())
}

// errorCode is the API error code of a failed call: the x-tickerall-error-code header (in the
// trailer, when given), else the google.rpc.ErrorInfo reason in the status details, else "".
func errorCode(err error, trailer metadata.MD) string {
	if v := trailer.Get("x-tickerall-error-code"); len(v) > 0 {
		return v[0]
	}
	for _, d := range status.Convert(err).Details() {
		if info, ok := d.(*errdetails.ErrorInfo); ok {
			return info.Reason
		}
	}
	return ""
}

// short is the start of a stream id, for log lines.
func short(id string) string {
	if len(id) > 8 {
		return id[:8]
	}
	return id
}

// ---- node grants and connection ---------------------------------------------------------

// requestGrant asks for a grant for this one account: read-only unless trades are
// benchmarked, then capped at the benchmark volume.
func requestGrant() (string, error) {
	req := map[string]any{"accountRefs": []string{accountRef}, "ttlSeconds": grantTTL}
	if trading {
		req["maxLots"] = volume
	} else {
		req["readOnly"] = true
	}
	body, _ := json.Marshal(req)
	r, _ := http.NewRequest(http.MethodPost, apiURL+"/v1/node/grant", bytes.NewReader(body))
	r.Header.Set("Authorization", "Bearer "+apiKey)
	r.Header.Set("Content-Type", "application/json")
	res, err := (&http.Client{Timeout: 15 * time.Second}).Do(r)
	if err != nil {
		return "", err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(res.Body)
		return "", fmt.Errorf("node grant: HTTP %d %s", res.StatusCode, b)
	}
	var out struct {
		Token string `json:"token"`
	}
	if err := json.NewDecoder(res.Body).Decode(&out); err != nil {
		return "", err
	}
	return out.Token, nil
}

// grant holds the current node grant, adds it to every call, and hands each fresh one to the
// open streams.
type grant struct {
	mu      sync.RWMutex
	token   string
	streams map[string]bool
}

func (g *grant) ctx(parent context.Context) context.Context {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return metadata.AppendToOutgoingContext(parent, "authorization", "Bearer "+g.token)
}

func (g *grant) bearer() string {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return "Bearer " + g.token
}

func (g *grant) call(secs int) (context.Context, context.CancelFunc) {
	return context.WithTimeout(g.ctx(context.Background()), time.Duration(secs)*time.Second)
}

func (g *grant) track(id string, on bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if on {
		g.streams[id] = true
	} else {
		delete(g.streams, id)
	}
}

// keepRenewing: every half grant lifetime, get a fresh grant and hand it to every open stream.
// After a failure, retry every 5 s (up to 6 times) before waiting for the next round.
func (g *grant) keepRenewing(renewConn *grpc.ClientConn, stop <-chan struct{}) {
	renew := pb.NewSessionServiceClient(renewConn)
	failures := 0
	for {
		delay := max(time.Duration(grantTTL)*time.Second/2, time.Second)
		if failures > 0 && failures < 6 {
			delay = 5 * time.Second
		}
		select {
		case <-stop:
			return
		case <-time.After(delay):
		}
		fresh, err := requestGrant()
		if err != nil {
			fmt.Printf("  renew: could not get a grant: %v\n", err)
			failures++
			continue
		}
		g.mu.Lock()
		g.token = fresh
		ids := make([]string, 0, len(g.streams))
		for id := range g.streams {
			ids = append(ids, id)
		}
		g.mu.Unlock()
		ok := true
		for _, id := range ids {
			ctx, cancel := g.call(10)
			r, err := renew.RenewStreamGrant(ctx, &pb.RenewStreamGrantRequest{StreamId: id})
			cancel()
			if err != nil {
				fmt.Printf("  renew stream %s... failed: %s\n", short(id), describe(err))
				ok = false
				continue
			}
			fmt.Printf("  renewed stream %s..., valid until %d\n", short(id), r.GetValidUntilUnix())
		}
		if ok {
			failures = 0
		} else {
			failures++
		}
	}
}

func dial() *grpc.ClientConn {
	creds := insecure.NewCredentials() // loopback only
	if nodeCA != "" {                  // the node serves TLS
		tlsCreds, err := credentials.NewClientTLSFromFile(nodeCA, "")
		if err != nil {
			log.Fatal(err)
		}
		creds = tlsCreds
	}
	conn, err := grpc.NewClient(nodeAddr, grpc.WithTransportCredentials(creds))
	if err != nil {
		log.Fatal(err)
	}
	return conn
}

// httpClient keeps connections alive, so a /healthz sample is one request, not a new connection.
func httpClient() *http.Client {
	t := &http.Transport{MaxIdleConnsPerHost: concurrency, IdleConnTimeout: 20 * time.Second}
	if nodeCA != "" {
		pem, err := os.ReadFile(nodeCA)
		if err != nil {
			log.Fatal(err)
		}
		pool := x509.NewCertPool()
		pool.AppendCertsFromPEM(pem)
		t.TLSClientConfig = &tls.Config{RootCAs: pool}
	}
	return &http.Client{Transport: t, Timeout: 30 * time.Second}
}

// ---- measurements -------------------------------------------------------------------------

type clients struct {
	health   pb.HealthServiceClient
	sessions pb.SessionServiceClient
	accounts pb.AccountServiceClient
	quotes   pb.QuoteServiceClient
	history  pb.HistoryServiceClient
	candles  pb.CandleServiceClient
	trades   pb.TradeServiceClient
}

// baselineRows: Health over both transports. No grant, no broker: transport + client cost.
func baselineRows(c clients, web *http.Client) []row {
	health := func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := c.health.Check(ctx, &pb.HealthCheckRequest{})
		return err
	}
	healthz := func() error {
		res, err := web.Get(nodeURL + "/healthz")
		if err != nil {
			return err
		}
		defer res.Body.Close()
		var v map[string]any
		if err := json.NewDecoder(res.Body).Decode(&v); err != nil {
			return err
		}
		if res.StatusCode != http.StatusOK {
			return fmt.Errorf("HTTP %d", res.StatusCode)
		}
		return nil
	}
	return []row{
		measure("baseline", "Health.Check", "grpc", health, iterations, warmup, min(concurrency, healthMaxConcurrency), rate),
		measure("baseline", "GET /healthz", "http", healthz, iterations, warmup, concurrency, rate),
	}
}

func unaryRows(c clients, g *grant, sessionID string, owned bool) []row {
	ref := &pb.SessionRef{SessionId: sessionID}
	ctx, cancel := g.call(10)
	sub, err := c.quotes.Subscribe(ctx, &pb.SubscribeRequest{SessionId: sessionID, Symbol: symbol})
	cancel()
	if err != nil {
		fmt.Printf("Subscribe %s: %s\n", symbol, describe(err))
	} else if !sub.Ok {
		fmt.Printf("Subscribe %s: %s\n", symbol, sub.Detail)
	}
	tf, hours := candleTimeframe, candleHours
	// wrap times one call with its own deadline and the current grant.
	wrap := func(secs int, f func(ctx context.Context) error) func() error {
		return func() error {
			ctx, cancel := g.call(secs)
			defer cancel()
			return f(ctx)
		}
	}
	calls := []struct {
		name string
		fn   func() error
	}{
		{"GetAccount", wrap(10, func(ctx context.Context) error { _, err := c.accounts.GetAccount(ctx, ref); return err })},
		{"ListPositions", wrap(10, func(ctx context.Context) error { _, err := c.accounts.ListPositions(ctx, ref); return err })},
		{"GetTicks", wrap(10, func(ctx context.Context) error { _, err := c.quotes.GetTicks(ctx, ref); return err })},
		{"ListSymbols", wrap(10, func(ctx context.Context) error {
			_, err := c.quotes.ListSymbols(ctx, &pb.ListSymbolsRequest{SessionId: sessionID})
			return err
		})},
		{"ListHistoryDeals", wrap(10, func(ctx context.Context) error { _, err := c.history.ListHistoryDeals(ctx, ref); return err })},
		{"GetCandles", wrap(30, func(ctx context.Context) error {
			var trailer metadata.MD
			_, err := c.candles.GetCandles(ctx, &pb.GetCandlesRequest{SessionId: sessionID, Symbol: symbol, Timeframe: &tf, Hours: &hours},
				grpc.Trailer(&trailer))
			if err != nil && errorCode(err, trailer) == "HISTORY_BUDGET_EXHAUSTED" {
				return errExhausted{"HISTORY_BUDGET_EXHAUSTED"}
			}
			return err
		})},
	}
	var rows []row
	for _, call := range calls {
		if call.name == "GetCandles" {
			if !owned && !candlesSet {
				// A reused session is your app's: candles would spend its history allowance.
				rows = append(rows, summarize("unary", call.name, "grpc", nil, 0, nil,
					"skipped on a reused session (it would spend the session's history allowance); set BENCH_CANDLE_ITERATIONS to run it"))
				continue
			}
			cr := candleRate
			if rate > 0 {
				cr = min(rate, candleRate)
			}
			rows = append(rows, measure("unary", call.name, "grpc", call.fn, candleIterations, 1, 1, cr))
		} else {
			rows = append(rows, measure("unary", call.name, "grpc", call.fn, iterations, warmup, concurrency, rate))
		}
	}
	return rows
}

// tickRows streams ticks for BENCH_SECONDS. Delivery = this machine's wall clock at receipt
// minus the node's node_time_ms, so it is only meaningful when both clocks agree (same
// machine, or NTP).
func tickRows(c clients, g *grant, sessionID string) ([]row, string) {
	ctx, stop := context.WithTimeout(g.ctx(runCtx), time.Duration(seconds*float64(time.Second)))
	defer stop()
	stream, err := c.quotes.StreamTicks(ctx, &pb.StreamTicksRequest{SessionId: sessionID, Symbols: symbols})
	if err != nil {
		return []row{summarize("ticks", "delivery (receive - node_time_ms)", "grpc", nil, 1, nil, describe(err))}, ""
	}
	if md, err := stream.Header(); err == nil {
		if v := md.Get("x-tickerall-stream-id"); len(v) > 0 {
			g.track(v[0], true)
			defer g.track(v[0], false)
		}
	}
	var delivery, gaps []float64
	perSymbol, order := map[string]int{}, []string{}
	var last time.Time
	started, ended := time.Now(), "time up"
	for {
		t, err := stream.Recv()
		if err != nil {
			if !errors.Is(err, io.EOF) && status.Code(err) != codes.DeadlineExceeded && status.Code(err) != codes.Canceled {
				ended = describe(err)
			}
			break
		}
		now := time.Now()
		wallMs := float64(now.UnixNano()) / 1e6
		if perSymbol[t.Symbol] == 0 {
			order = append(order, t.Symbol) // the first tick of a symbol is its current quote, maybe old
		} else {
			delivery = append(delivery, wallMs-float64(t.NodeTimeMs))
		}
		perSymbol[t.Symbol]++
		if !last.IsZero() {
			gaps = append(gaps, float64(now.Sub(last).Nanoseconds())/1e6)
		}
		last = now
	}
	elapsed := time.Since(started).Seconds()
	if runCtx.Err() != nil {
		ended = "stopped"
	}
	total, counts := 0, []string{}
	for _, s := range order {
		total += perSymbol[s]
		counts = append(counts, fmt.Sprintf("%s %d", s, perSymbol[s]))
	}
	if len(counts) == 0 {
		counts = []string{"no ticks"}
	}
	rows := []row{
		summarize("ticks", "delivery (receive - node_time_ms)", "grpc", delivery, 0, nil,
			strings.Join(counts, ", ")+"; ended: "+ended),
		summarize("ticks", "inter-arrival", "grpc", gaps, 0, perSecond(float64(total)/elapsed), ""),
	}
	clock := "same clock assumed: valid only on the node's machine or with NTP on both; " +
		"node_time_ms is whole ms, so values within 1 ms are rounding"
	negative, lowest := 0, 0.0
	for _, d := range delivery {
		if d < 0 {
			negative++
			lowest = min(lowest, d)
		}
	}
	if negative > 0 {
		clock += fmt.Sprintf("\n  %d negative delivery value(s), lowest %.2f ms", negative, lowest)
		if lowest < -1 {
			clock += ": the two clocks disagree, so the delivery numbers are not valid"
		}
	}
	return rows, clock
}

// openSession reuses a session the node holds for this account, otherwise opens one, timed
// once. Never retried: a failure is often a wrong password, and brokers count failed logins.
func openSession(c clients, g *grant) (string, bool, row) {
	ctx, cancel := g.call(10)
	listed, err := c.sessions.ListSessions(ctx, &pb.ListSessionsRequest{})
	cancel()
	if err != nil {
		log.Fatalf("ListSessions: %s", describe(err))
	}
	for _, s := range listed.Sessions { // a one-account grant lists only this account's sessions
		if s.Alive && s.Account == login {
			fmt.Printf("Using the node's open session for %d (%s)\n", login, s.SessionId)
			return s.SessionId, false, summarize("open", "CreateSession -> warm", "grpc", nil, 0, nil, "session reused, not measured")
		}
	}
	req := &pb.CreateSessionRequest{Account: login, Password: password, Server: server}
	if host != "" {
		p := uint32(port)
		req.Host, req.Port = host, &p
	}
	ctx, cancel = g.call(60)
	t0 := time.Now()
	created, err := c.sessions.CreateSession(ctx, req)
	ms := float64(time.Since(t0).Nanoseconds()) / 1e6
	cancel()
	if err != nil {
		log.Fatalf("CreateSession failed, stopping (not retried): %s", describe(err))
	}
	if created.SessionId == "" {
		log.Fatalf("CreateSession failed, stopping (not retried): %s", created.Detail)
	}
	fmt.Printf("Opened session for %d (warm=%v)\n", login, created.Warm)
	return created.SessionId, true, summarize("open", "CreateSession -> warm", "grpc", []float64{ms}, 0, nil,
		fmt.Sprintf("warm=%v", created.Warm))
}

// trader runs the demo trades and remembers what it opened, so cleanup closes only that.
type trader struct {
	c       clients
	g       *grant
	ref     *pb.SessionRef
	pending []uint64 // opened and not closed yet
	every   []uint64 // every position this run opened
}

func (t *trader) requireDemo() error {
	ctx, cancel := t.g.call(10)
	defer cancel()
	a, err := t.c.accounts.GetAccount(ctx, t.ref)
	if err != nil {
		return err
	}
	if a.AccountType != "Demo" {
		return fmt.Errorf("refusing to trade: the broker reports this account as %q, not \"Demo\"", a.AccountType)
	}
	return nil
}

func (t *trader) tickets() (map[uint64]bool, error) {
	ctx, cancel := t.g.call(10)
	defer cancel()
	ps, err := t.c.accounts.ListPositions(ctx, t.ref)
	if err != nil {
		return nil, err
	}
	out := map[uint64]bool{}
	for _, p := range ps.Positions {
		out[p.Ticket] = true
	}
	return out, nil
}

// findOpened: the position an order with a lost reply opened (new since before, same symbol,
// side and volume, no SL/TP; the newest if several), or 0 after 5 s: not filled. Another app
// opening the same position in those seconds could be mistaken for it.
func (t *trader) findOpened(before map[uint64]bool) uint64 {
	for i := 0; i < 10; i++ {
		ctx, cancel := t.g.call(10)
		ps, err := t.c.accounts.ListPositions(ctx, t.ref)
		cancel()
		if err == nil {
			var best *pb.Position
			for _, p := range ps.Positions {
				if !before[p.Ticket] && p.Symbol == symbol && p.Side == "Buy" && p.Volume > volume-1e-9 && p.Volume < volume+1e-9 &&
					p.Sl == 0 && p.Tp == 0 && // the benchmark sets no SL/TP
					(best == nil || p.OpenTimeMs > best.OpenTimeMs || (p.OpenTimeMs == best.OpenTimeMs && p.Ticket > best.Ticket)) {
					best = p
				}
			}
			if best != nil {
				return best.Ticket
			}
		}
		time.Sleep(500 * time.Millisecond)
	}
	return 0
}

func (t *trader) opened(ticket uint64) {
	t.pending = append(t.pending, ticket)
	t.every = append(t.every, ticket)
}

func (t *trader) closed(ticket uint64) {
	t.pending = slices.DeleteFunc(t.pending, func(x uint64) bool { return x == ticket })
}

// run: BENCH_TRADES rounds of Demo check, OpenMarket, Demo check, ClosePosition.
func (t *trader) run() []row {
	var opens, closes []float64
	openCodes, closeCodes := map[uint32]int{}, map[uint32]int{}
	openRefused, closeRefused := 0, 0 // failed or refused calls
	if err := t.requireDemo(); err != nil {
		fmt.Println(err)
		return nil
	}
	fmt.Println("  account_type \"Demo\" (checked again before every open and close)")
	for i := 1; i <= trades && runCtx.Err() == nil; i++ {
		if err := t.requireDemo(); err != nil {
			fmt.Println(err)
			break
		}
		before, err := t.tickets()
		if err != nil {
			fmt.Printf("  ListPositions: %s\n", describe(err))
			break
		}
		ctx, cancel := t.g.call(30)
		t0 := time.Now()
		o, err := t.c.trades.OpenMarket(ctx, &pb.OpenMarketRequest{SessionId: t.ref.SessionId, Symbol: symbol, Buy: true,
			Volume: volume, Comment: ptrS("tickerall benchmark")})
		openMs := float64(time.Since(t0).Nanoseconds()) / 1e6
		cancel()
		if err != nil { // the order may still have filled: look for it
			openRefused++
			fmt.Printf("  trade %d: OpenMarket %s\n", i, describe(err))
			if found := t.findOpened(before); found != 0 {
				t.opened(found)
			}
			break
		}
		openCodes[o.GetRetcode()]++
		if !o.Ok || !o.Accepted {
			openRefused++
			fmt.Printf("  trade %d: OpenMarket refused: retcode=%d %q\n", i, o.GetRetcode(), o.Detail)
			break
		}
		ticket := o.GetPositionTicket()
		if o.PositionTicket == nil {
			ticket = t.findOpened(before)
		}
		if ticket == 0 {
			fmt.Printf("  trade %d: accepted but no position found\n", i)
			break
		}
		t.opened(ticket)
		opens = append(opens, openMs)

		if err := t.requireDemo(); err != nil {
			fmt.Println(err)
			break
		}
		ctx, cancel = t.g.call(30)
		t0 = time.Now()
		cl, err := t.c.trades.ClosePosition(ctx, &pb.ClosePositionRequest{SessionId: t.ref.SessionId, Ticket: ticket})
		closeMs := float64(time.Since(t0).Nanoseconds()) / 1e6
		cancel()
		if err != nil {
			closeRefused++
			fmt.Printf("  trade %d: ClosePosition %s\n", i, describe(err))
			break
		}
		closeCodes[cl.GetRetcode()]++
		fmt.Printf("  trade %d: ticket %d open %.2f ms (retcode %d), close %.2f ms (retcode %d)\n",
			i, ticket, openMs, o.GetRetcode(), closeMs, cl.GetRetcode())
		if !cl.Ok || !cl.Accepted {
			closeRefused++
			fmt.Printf("  trade %d: ClosePosition refused: %q\n", i, cl.Detail)
			break
		}
		t.closed(ticket)
		closes = append(closes, closeMs)
		select { // one round per second at most
		case <-runCtx.Done():
		case <-time.After(time.Second):
		}
	}
	return []row{
		summarize("trade", "OpenMarket", "grpc", opens, openRefused, nil, tally(openCodes)),
		summarize("trade", "ClosePosition", "grpc", closes, closeRefused, nil, tally(closeCodes)),
	}
}

// cleanup closes what this run opened (Demo checked first), then waits until the node no
// longer lists those positions (the list can lag a moment behind a trade).
func (t *trader) cleanup() {
	for _, ticket := range slices.Clone(t.pending) {
		if err := t.requireDemo(); err != nil {
			fmt.Printf("  cleanup: could not close %d: %v\n", ticket, err)
			continue
		}
		ctx, cancel := t.g.call(30)
		cl, err := t.c.trades.ClosePosition(ctx, &pb.ClosePositionRequest{SessionId: t.ref.SessionId, Ticket: ticket})
		cancel()
		if err != nil {
			fmt.Printf("  cleanup: could not close %d: %s\n", ticket, describe(err))
			continue
		}
		fmt.Printf("  cleanup: ClosePosition %d: accepted=%v retcode=%d\n", ticket, cl.Accepted, cl.GetRetcode())
		if cl.Ok && cl.Accepted {
			t.closed(ticket)
		}
	}
	left, listed := 0, 0
	for i := 0; i < 20; i++ {
		now, err := t.tickets()
		if err != nil {
			break
		}
		left, listed = 0, len(now)
		for _, ticket := range t.every {
			if now[ticket] {
				left++
			}
		}
		if left == 0 {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	fmt.Printf("positions opened by this run: %d, still listed: %d (the account lists %d open position(s))\n",
		len(t.every), left, listed)
}

func ptrS(s string) *string { return &s }

// tally lists retcodes with their counts, e.g. "retcodes: 10009 x3".
func tally(codes map[uint32]int) string {
	keys := make([]uint32, 0, len(codes))
	for k := range codes {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	parts := []string{}
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%d x%d", k, codes[k]))
	}
	if len(parts) == 0 {
		return "retcodes: -"
	}
	return "retcodes: " + strings.Join(parts, ", ")
}

// ---- main ---------------------------------------------------------------------------------

func main() {
	for _, b := range bench {
		if !slices.Contains([]string{"baseline", "unary", "ticks", "open", "trade"}, b) {
			log.Fatalf("BENCH: unknown %q; choose from baseline, unary, ticks, open, trade", b)
		}
	}
	if has("trade") && trades <= 0 {
		fmt.Println("trade: skipped (set BENCH_TRADES=1..20 to run it; demo accounts only)")
	}
	var stopSignals context.CancelFunc
	runCtx, stopSignals = signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()

	conn := dial()
	defer conn.Close()
	renewConn := dial() // renewals on a connection of their own
	defer renewConn.Close()
	c := clients{
		health: pb.NewHealthServiceClient(conn), sessions: pb.NewSessionServiceClient(conn),
		accounts: pb.NewAccountServiceClient(conn), quotes: pb.NewQuoteServiceClient(conn),
		history: pb.NewHistoryServiceClient(conn), candles: pb.NewCandleServiceClient(conn),
		trades: pb.NewTradeServiceClient(conn),
	}
	token, err := requestGrant()
	if err != nil {
		log.Fatal(err)
	}
	g := &grant{token: token, streams: map[string]bool{}}
	stopRenew := make(chan struct{})
	defer close(stopRenew)
	go g.keepRenewing(renewConn, stopRenew)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	h, err := c.health.Check(ctx, &pb.HealthCheckRequest{})
	cancel()
	if err != nil {
		log.Fatalf("Health: %s (is the node running at %s?)", describe(err), nodeAddr)
	}
	features := h.Features
	if features == nil {
		features = []string{}
	}
	environment := map[string]any{
		"client":            "go " + strings.TrimPrefix(runtime.Version(), "go") + ", grpc-go " + grpc.Version,
		"os":                runtime.GOOS,
		"arch":              runtime.GOARCH,
		"cpus":              runtime.NumCPU(),
		"node_version":      h.NodeVersion,
		"node_features":     features,
		"grpc_addr":         nodeAddr,
		"grpc_tls":          nodeCA != "",
		"http_url":          nodeURL,
		"http_tls":          strings.HasPrefix(nodeURL, "https://"),
		"concurrency":       concurrency,
		"iterations":        iterations,
		"warmup":            warmup,
		"rate":              rate,
		"candle_iterations": candleIterations,
		"seconds":           seconds,
		"symbols":           symbols,
		"server":            server,
		"bench":             bench,
	}
	capText := "no rate cap"
	if rate > 0 {
		capText = fmt.Sprintf("at most %g/s", rate)
	}
	tlsText := "plaintext"
	if nodeCA != "" {
		tlsText = "TLS"
	}
	fmt.Printf("Node %s at %s (gRPC, %s); %d calls after %d warm-up, concurrency %d, %s\n",
		h.NodeVersion, nodeAddr, tlsText, iterations, warmup, concurrency, capText)

	var (
		rows      []row
		extra     = map[string]any{}
		sessionID string
		owned     bool
		t         *trader
	)
	defer func() {
		if t != nil && len(t.every) > 0 {
			t.cleanup()
		}
		if sessionID != "" && owned && !keepSession {
			ctx, cancel := g.call(10)
			_, err := c.sessions.CloseSession(ctx, &pb.SessionRef{SessionId: sessionID})
			cancel()
			if err != nil {
				fmt.Printf("CloseSession: %s\n", describe(err))
			} else {
				fmt.Printf("Closed session %s\n", sessionID)
			}
		} else if sessionID != "" && owned {
			fmt.Printf("Left session %s open (BENCH_KEEP_SESSION=1)\n", sessionID)
		}
		if outPath != "" && len(rows) > 0 {
			if err := writeOut(outPath, environment, rows, extra); err != nil {
				fmt.Printf("BENCH_OUT: %v\n", err)
			} else {
				fmt.Printf("\nwrote %s\n", outPath)
			}
		}
	}()

	web := httpClient()
	if has("baseline") || has("unary") {
		rows = append(rows, baselineRows(c, web)...)
	}
	baseline := func() []row {
		var out []row
		for _, r := range rows {
			if r.Measurement == "baseline" {
				out = append(out, r)
			}
		}
		return out
	}
	if runCtx.Err() == nil && (has("unary") || has("ticks") || has("open") || trading) {
		var openRow row
		sessionID, owned, openRow = openSession(c, g)
		if owned || has("open") {
			rows = append(rows, openRow)
			printTable("open (one CreateSession, timed once; never retried)", []row{openRow})
		}
	}
	if has("baseline") && !has("unary") {
		printTable("baseline", baseline())
	}
	if has("unary") && runCtx.Err() == nil {
		u := unaryRows(c, g, sessionID, owned)
		rows = append(rows, u...)
		title := fmt.Sprintf("unary (GetCandles: %d calls of %s x %g h, at most %g/s)", candleIterations, candleTimeframe,
			candleHours, candleRate)
		if !owned && !candlesSet {
			title = "unary"
		}
		printTable(title, append(baseline(), u...))
	}
	if has("ticks") && runCtx.Err() == nil {
		fmt.Printf("\nStreaming %s for %g s ...\n", strings.Join(symbols, ", "), seconds)
		tr, clock := tickRows(c, g, sessionID)
		rows = append(rows, tr...)
		extra["ticks_clock"] = clock
		printTable("ticks (StreamTicks)", tr)
		fmt.Println(clock)
	}
	if trading && runCtx.Err() == nil {
		fmt.Printf("\nTrading %d x %g %s (demo only) ...\n", trades, volume, symbol)
		t = &trader{c: c, g: g, ref: &pb.SessionRef{SessionId: sessionID}}
		tr := t.run()
		rows = append(rows, tr...)
		printTable("trade (round trip to the broker)", tr)
	}
	if runCtx.Err() != nil {
		fmt.Println("\nstopping")
	}
}
