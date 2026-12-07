// TickerAll Node quickstart (Go, gRPC).
//
// Connects to a running TickerAll Node, opens a session for one MT5 account, reads the
// account and its positions, streams ticks while renewing the node grant in place, and
// (only with DEMO_TRADE=1, on a demo account) opens and closes a 0.01-lot position.
//
// See README.md in this folder for setup.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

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

// whole reads a whole-number setting (at least lo, at most hi) and stops on anything else.
func whole(name, fallback string, lo, hi uint64) uint64 {
	v, err := strconv.ParseUint(env(name, fallback), 10, 64)
	if err != nil || v < lo || v > hi {
		log.Fatalf("%s must be a whole number from %d to %d", name, lo, hi)
	}
	return v
}

var (
	apiURL     = strings.TrimRight(env("TICKERALL_API_URL", "https://api.tickerall.com"), "/")
	apiKey     = env("TICKERALL_API_KEY", "")
	nodeAddr   = env("NODE_GRPC_ADDR", "127.0.0.1:8081")
	login      = whole("MT5_LOGIN", "", 1, math.MaxUint64)
	password   = env("MT5_PASSWORD", "")
	server     = env("MT5_SERVER", "")
	host       = os.Getenv("MT5_HOST") // optional: pin one trade server; empty = node resolves MT5_SERVER
	port       = whole("MT5_PORT", "443", 1, 65535)
	symbol     = env("SYMBOL", "EURUSD")
	streamSecs = parseSeconds(env("STREAM_SECONDS", "30"))
	printLimit = parsePrintTicks(env("PRINT_TICKS", "3"))
	grantTTL   = max(60, min(int(whole("GRANT_TTL_SECONDS", "300", 0, math.MaxInt32)), 300)) // grants live 60 to 300 s
	accountRef = fmt.Sprintf("%s/%d", strings.ToLower(server), login)
)

func parseSeconds(v string) float64 {
	s, err := strconv.ParseFloat(v, 64)
	if err != nil || s < 0 {
		log.Fatalf("STREAM_SECONDS must be a number of seconds")
	}
	return s
}

// parsePrintTicks reads PRINT_TICKS: how many ticks to print, a number or "all" (-1).
func parsePrintTicks(v string) int {
	if strings.EqualFold(v, "all") {
		return -1
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		log.Fatalf("PRINT_TICKS must be a number or \"all\"")
	}
	return n
}

// ---- node grants ------------------------------------------------------------------------

// requestGrant asks the TickerAll API for a node grant scoped to this one account.
func requestGrant() (string, error) {
	body, _ := json.Marshal(map[string]any{"accountRefs": []string{accountRef}, "ttlSeconds": grantTTL})
	req, _ := http.NewRequest(http.MethodPost, apiURL+"/v1/node/grant", bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+apiKey)
	req.Header.Set("Content-Type", "application/json")
	res, err := (&http.Client{Timeout: 15 * time.Second}).Do(req)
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
		Exp   int64  `json:"exp"`
	}
	if err := json.NewDecoder(res.Body).Decode(&out); err != nil {
		return "", err
	}
	return out.Token, nil
}

// grant holds the current node grant and adds it to every call.
type grant struct {
	mu    sync.RWMutex
	token string
}

func (g *grant) set(t string) { g.mu.Lock(); g.token = t; g.mu.Unlock() }

func (g *grant) ctx(parent context.Context) context.Context {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return metadata.AppendToOutgoingContext(parent, "authorization", "Bearer "+g.token)
}

// ---- connection -------------------------------------------------------------------------

func dial() *grpc.ClientConn {
	creds := insecure.NewCredentials() // loopback only
	if ca := os.Getenv("NODE_GRPC_CA"); ca != "" {
		// TLS when the node is reachable beyond localhost.
		tlsCreds, err := credentials.NewClientTLSFromFile(ca, "")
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

func describe(err error) string {
	s := status.Convert(err)
	return fmt.Sprintf("%s %s", s.Code(), s.Message())
}

func main() {
	conn := dial()
	defer conn.Close()
	renewConn := dial() // renewals on a connection of their own
	defer renewConn.Close()

	token, err := requestGrant()
	if err != nil {
		log.Fatal(err)
	}
	g := &grant{token: token}
	bg := context.Background()
	timeout := func(secs int) (context.Context, context.CancelFunc) {
		return context.WithTimeout(g.ctx(bg), time.Duration(secs)*time.Second)
	}

	ctx, cancel := context.WithTimeout(bg, 5*time.Second)
	h, err := pb.NewHealthServiceClient(conn).Check(ctx, &pb.HealthCheckRequest{})
	cancel()
	if err != nil {
		log.Fatalf("Health: %s", describe(err))
	}
	fmt.Printf("Health: status=%s version=%s\n", h.Status, h.NodeVersion)

	sessions := pb.NewSessionServiceClient(conn)
	accounts := pb.NewAccountServiceClient(conn)
	quotes := pb.NewQuoteServiceClient(conn)
	trades := pb.NewTradeServiceClient(conn)

	// CreateSession connects the broker account. Never retry it automatically: a failure is
	// often a wrong password, and brokers count repeated failed logins.
	t0 := time.Now()
	ctx, cancel = timeout(60)
	req := &pb.CreateSessionRequest{Account: login, Password: password, Server: server}
	if host != "" { // host/port only when set; otherwise the node resolves the server name
		brokerPort := uint32(port)
		req.Host, req.Port = host, &brokerPort
	}
	created, err := sessions.CreateSession(ctx, req)
	cancel()
	if err != nil {
		log.Fatalf("CreateSession: %s", describe(err))
	}
	ref := &pb.SessionRef{SessionId: created.SessionId}
	fmt.Printf("CreateSession: warm=%v in %.1fs\n", created.Warm, time.Since(t0).Seconds())
	defer func() {
		ctx, cancel := timeout(10)
		defer cancel()
		if c, err := sessions.CloseSession(ctx, ref); err == nil {
			fmt.Printf("CloseSession: closed=%v\n", c.Closed)
		} else {
			fmt.Printf("CloseSession: %s\n", describe(err))
		}
	}()

	// Every half grant lifetime: get a fresh grant and hand it to every open stream. After a
	// failure, retry every 5 s (up to 6 times) before waiting for the next round.
	var streamsMu sync.Mutex
	openStreams := map[string]bool{}
	stopRenew := make(chan struct{})
	defer close(stopRenew)
	go func() {
		renew := pb.NewSessionServiceClient(renewConn)
		failures := 0
		for {
			delay := max(time.Duration(grantTTL)*time.Second/2, time.Second)
			if failures > 0 && failures < 6 {
				delay = 5 * time.Second
			}
			select {
			case <-stopRenew:
				return
			case <-time.After(delay):
			}
			fresh, err := requestGrant()
			if err != nil {
				fmt.Printf("  renew: could not get a grant: %v\n", err)
				failures++
				continue
			}
			g.set(fresh)
			streamsMu.Lock()
			ids := make([]string, 0, len(openStreams))
			for id := range openStreams {
				ids = append(ids, id)
			}
			streamsMu.Unlock()
			ok := true
			for _, id := range ids {
				ctx, cancel := timeout(10)
				r, err := renew.RenewStreamGrant(ctx, &pb.RenewStreamGrantRequest{StreamId: id})
				cancel()
				if err != nil {
					fmt.Printf("  renew stream %s... failed: %s\n", id[:8], describe(err))
					ok = false
					continue
				}
				fmt.Printf("  renewed stream %s..., valid until %d\n", id[:8], r.GetValidUntilUnix())
			}
			if ok {
				failures = 0
			} else {
				failures++
			}
		}
	}()

	ctx, cancel = timeout(10)
	a, err := accounts.GetAccount(ctx, ref)
	cancel()
	if err != nil {
		log.Printf("GetAccount: %s", describe(err))
		return
	}
	fmt.Printf("GetAccount: type=%s balance=%v equity=%v leverage=%v\n",
		a.AccountType, a.GetBalance(), a.GetEquity(), a.GetLeverage())
	ctx, cancel = timeout(10)
	ps, err := accounts.ListPositions(ctx, ref)
	cancel()
	if err != nil {
		log.Printf("ListPositions: %s", describe(err))
		return
	}
	fmt.Printf("ListPositions: %d open\n", len(ps.Positions))
	for i, p := range ps.Positions {
		if i == 5 {
			break
		}
		fmt.Printf("  %d %s %s %v @ %v\n", p.Ticket, p.Symbol, p.Side, p.Volume, p.OpenPrice)
	}

	// Stream ticks. The stream id arrives in the header metadata; the renewal loop hands each
	// fresh grant to it, so the stream outlives the grant it was opened with.
	streamCtx, stopStream := context.WithTimeout(g.ctx(bg), time.Duration(streamSecs*float64(time.Second)))
	stream, err := quotes.StreamTicks(streamCtx, &pb.StreamTicksRequest{SessionId: created.SessionId, Symbols: []string{symbol}})
	if err != nil {
		stopStream()
		log.Printf("StreamTicks: %s", describe(err))
		return
	}
	var streamID string
	if md, err := stream.Header(); err == nil {
		if v := md.Get("x-tickerall-stream-id"); len(v) > 0 {
			streamID = v[0]
			streamsMu.Lock()
			openStreams[streamID] = true
			streamsMu.Unlock()
		}
	}
	count := 0
	for {
		t, err := stream.Recv()
		if err != nil {
			if !errors.Is(err, io.EOF) && status.Code(err) != codes.DeadlineExceeded {
				fmt.Printf("  tick stream ended: %s\n", describe(err))
			}
			break
		}
		count++
		if printLimit < 0 || count <= printLimit {
			fmt.Printf("  tick #%d %s bid=%v ask=%v\n", t.Seq, t.Symbol, t.GetBid(), t.GetAsk())
		}
	}
	stopStream()
	streamsMu.Lock()
	delete(openStreams, streamID)
	streamsMu.Unlock()
	fmt.Printf("StreamTicks %s: %d ticks in %.0fs\n", symbol, count, streamSecs)

	if os.Getenv("DEMO_TRADE") == "1" {
		demoTrade(accounts, trades, ref, timeout)
	}
}

// demoTrade: DEMO ACCOUNTS ONLY: open 0.01 lot and close it again.
func demoTrade(accounts pb.AccountServiceClient, trades pb.TradeServiceClient, ref *pb.SessionRef,
	timeout func(int) (context.Context, context.CancelFunc)) {
	ctx, cancel := timeout(10)
	a, err := accounts.GetAccount(ctx, ref)
	cancel()
	if err != nil {
		fmt.Printf("GetAccount: %s\n", describe(err))
		return
	}
	if a.AccountType != "Demo" {
		fmt.Printf("Demo trade skipped: the broker reports this account as %q, not \"Demo\"\n", a.AccountType)
		return
	}
	ctx, cancel = timeout(30)
	o, err := trades.OpenMarket(ctx, &pb.OpenMarketRequest{SessionId: ref.SessionId, Symbol: symbol, Buy: true, Volume: 0.01})
	cancel()
	if err != nil {
		fmt.Printf("OpenMarket: %s\n", describe(err))
		return
	}
	fmt.Printf("OpenMarket: ok=%v accepted=%v ticket=%d retcode=%d detail=%q\n",
		o.Ok, o.Accepted, o.GetPositionTicket(), o.GetRetcode(), o.Detail)
	if !o.Accepted || o.PositionTicket == nil {
		return
	}
	ctx, cancel = timeout(30)
	c, err := trades.ClosePosition(ctx, &pb.ClosePositionRequest{SessionId: ref.SessionId, Ticket: o.GetPositionTicket()})
	cancel()
	if err != nil {
		fmt.Printf("ClosePosition: %s\n", describe(err))
		return
	}
	fmt.Printf("ClosePosition: ok=%v accepted=%v detail=%q\n", c.Ok, c.Accepted, c.Detail)
}
