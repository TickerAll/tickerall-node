//! TickerAll Node quickstart (Rust, gRPC with tonic).
//!
//! Connects to a running TickerAll Node, opens a session for one MT5 account, reads the
//! account and its positions, streams ticks while renewing the node grant in place, and
//! (only with DEMO_TRADE=1, on a demo account) opens and closes a 0.01-lot position.
//!
//! See README.md in this folder for setup.

// tonic returns `Status` unboxed, as its own API does.
#![allow(clippy::result_large_err)]

use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use tokio_stream::StreamExt;
use tonic::metadata::MetadataValue;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::{Certificate, Channel, ClientTlsConfig};
use tonic::{Request, Status};

pub mod pb {
    tonic::include_proto!("tickerall.node.v1");
}

use pb::account_service_client::AccountServiceClient;
use pb::health_service_client::HealthServiceClient;
use pb::quote_service_client::QuoteServiceClient;
use pb::session_service_client::SessionServiceClient;
use pb::trade_service_client::TradeServiceClient;

type Error = Box<dyn std::error::Error + Send + Sync>;

fn env(name: &str, fallback: Option<&str>) -> String {
    match std::env::var(name).ok().filter(|v| !v.is_empty()) {
        Some(v) => v,
        None => fallback
            .map(str::to_owned)
            .unwrap_or_else(|| panic!("{name} is required")),
    }
}

struct Config {
    api_url: String,
    api_key: String,
    node: String,
    login: u64,
    password: String,
    server: String,
    /// Optional: pin one trade server. Empty = the node resolves `server` itself.
    host: String,
    port: u32,
    symbol: String,
    stream_secs: u64,
    /// How many ticks to print; `None` = all (PRINT_TICKS=all).
    print_ticks: Option<u64>,
    grant_ttl: u64,
}

impl Config {
    fn from_env() -> Config {
        Config {
            api_url: env("TICKERALL_API_URL", Some("https://api.tickerall.com"))
                .trim_end_matches('/')
                .to_owned(),
            api_key: env("TICKERALL_API_KEY", None),
            node: env("NODE_GRPC_ADDR", Some("127.0.0.1:8081")),
            login: env("MT5_LOGIN", None)
                .parse()
                .expect("MT5_LOGIN is a number"),
            password: env("MT5_PASSWORD", None),
            server: env("MT5_SERVER", None),
            host: std::env::var("MT5_HOST").unwrap_or_default(),
            port: env("MT5_PORT", Some("443"))
                .parse()
                .expect("MT5_PORT is a number"),
            symbol: env("SYMBOL", Some("EURUSD")),
            stream_secs: env("STREAM_SECONDS", Some("30"))
                .parse()
                .expect("STREAM_SECONDS"),
            print_ticks: match env("PRINT_TICKS", Some("3")).to_lowercase().as_str() {
                "all" => None,
                n => Some(n.parse().expect("PRINT_TICKS is a number or \"all\"")),
            },
            grant_ttl: env("GRANT_TTL_SECONDS", Some("300"))
                .parse()
                .expect("GRANT_TTL_SECONDS"),
        }
    }

    fn account_ref(&self) -> String {
        format!("{}/{}", self.server.to_lowercase(), self.login)
    }
}

// ---- node grants ---------------------------------------------------------------------

/// Asks the TickerAll API for a node grant scoped to this one account.
async fn request_grant(cfg: &Config) -> Result<String, Error> {
    let res = reqwest::Client::new()
        .post(format!("{}/v1/node/grant", cfg.api_url))
        .bearer_auth(&cfg.api_key)
        .json(
            &serde_json::json!({ "accountRefs": [cfg.account_ref()], "ttlSeconds": cfg.grant_ttl }),
        )
        .timeout(Duration::from_secs(15))
        .send()
        .await?;
    let status = res.status();
    let body: serde_json::Value = res.json().await?;
    match body["token"].as_str() {
        Some(t) if status.is_success() => Ok(t.to_owned()),
        _ => Err(format!("node grant: HTTP {status} {body}").into()),
    }
}

/// Adds the current grant to every call; the renewal task swaps it in place.
#[derive(Clone, Default)]
struct Grant(Arc<RwLock<Option<MetadataValue<tonic::metadata::Ascii>>>>);

impl Grant {
    fn set(&self, token: &str) {
        let v = format!("Bearer {token}").parse().expect("ASCII grant");
        *self.0.write().unwrap() = Some(v);
    }
}

impl tonic::service::Interceptor for Grant {
    fn call(&mut self, mut req: Request<()>) -> Result<Request<()>, Status> {
        if let Some(v) = self.0.read().unwrap().as_ref() {
            req.metadata_mut().insert("authorization", v.clone());
        }
        Ok(req)
    }
}

type Authed = InterceptedService<Channel, Grant>;

/// Open stream ids (from `x-tickerall-stream-id`) that the renewal task keeps alive.
type OpenStreams = Arc<Mutex<Vec<String>>>;

/// Every half grant lifetime: get a fresh grant and hand it to every open stream. After a
/// failure, retry every 5 s (up to 6 times) before waiting for the next round.
fn spawn_renewal(cfg: Arc<Config>, ch: Channel, grant: Grant, streams: OpenStreams) {
    tokio::spawn(async move {
        let mut sessions = SessionServiceClient::with_interceptor(ch, grant.clone());
        let mut failures = 0u32;
        loop {
            let delay = if (1..6).contains(&failures) {
                5
            } else {
                (cfg.grant_ttl / 2).max(1)
            };
            tokio::time::sleep(Duration::from_secs(delay)).await;
            match request_grant(&cfg).await {
                Ok(t) => grant.set(&t),
                Err(e) => {
                    println!("  renew: could not get a grant: {e}");
                    failures += 1;
                    continue;
                }
            }
            let mut ok = true;
            let ids = streams.lock().unwrap().clone();
            for id in ids {
                let req = pb::RenewStreamGrantRequest {
                    stream_id: id.clone(),
                };
                match sessions.renew_stream_grant(req).await {
                    Ok(r) => println!(
                        "  renewed stream {}..., valid until {:?}",
                        &id[..8],
                        r.into_inner().valid_until_unix
                    ),
                    Err(e) => {
                        println!(
                            "  renew stream {}... failed: {:?} {}",
                            &id[..8],
                            e.code(),
                            e.message()
                        );
                        ok = false;
                    }
                }
            }
            failures = if ok { 0 } else { failures + 1 };
        }
    });
}

// ---- connection ----------------------------------------------------------------------

/// A new connection to the node: TLS when NODE_GRPC_CA is set, plaintext (loopback) otherwise.
async fn connect(cfg: &Config) -> Result<Channel, Error> {
    let tls_ca = std::env::var("NODE_GRPC_CA").ok().filter(|v| !v.is_empty());
    let scheme = if tls_ca.is_some() { "https" } else { "http" };
    let mut ep = Channel::from_shared(format!("{scheme}://{}", cfg.node))?
        .connect_timeout(Duration::from_secs(5));
    if let Some(ca) = tls_ca {
        let tls = ClientTlsConfig::new().ca_certificate(Certificate::from_pem(std::fs::read(ca)?));
        ep = ep.tls_config(tls)?;
    }
    Ok(ep.connect().await?)
}

fn with_deadline<T>(msg: T, secs: u64) -> Request<T> {
    let mut req = Request::new(msg);
    req.set_timeout(Duration::from_secs(secs));
    req
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let cfg = Arc::new(Config::from_env());
    let ch = connect(&cfg).await?;
    let grant = Grant::default();
    grant.set(&request_grant(&cfg).await?);

    let h = HealthServiceClient::new(ch.clone())
        .check(with_deadline(pb::HealthCheckRequest {}, 5))
        .await?
        .into_inner();
    println!("Health: status={} version={}", h.status, h.node_version);

    let mut sessions: SessionServiceClient<Authed> =
        SessionServiceClient::with_interceptor(ch.clone(), grant.clone());
    let mut accounts = AccountServiceClient::with_interceptor(ch.clone(), grant.clone());
    let mut quotes = QuoteServiceClient::with_interceptor(ch.clone(), grant.clone());
    let mut trades = TradeServiceClient::with_interceptor(ch.clone(), grant.clone());

    // CreateSession connects the broker account. Never retry it automatically: a failure is
    // often a wrong password, and brokers count repeated failed logins.
    let t0 = Instant::now();
    let created = sessions
        .create_session(with_deadline(
            pb::CreateSessionRequest {
                account: cfg.login,
                password: cfg.password.clone(),
                // host/port only when set; otherwise the node resolves the server name.
                host: cfg.host.clone(),
                port: (!cfg.host.is_empty()).then_some(cfg.port),
                server: cfg.server.clone(),
            },
            60,
        ))
        .await?
        .into_inner();
    println!(
        "CreateSession: warm={} in {:.1?}",
        created.warm,
        t0.elapsed()
    );
    let session = || pb::SessionRef {
        session_id: created.session_id.clone(),
    };

    // Renewals go on a connection of their own: a connection whose stream slots are all
    // taken cannot carry the renewal that keeps those streams alive.
    let open_streams = OpenStreams::default();
    spawn_renewal(
        cfg.clone(),
        connect(&cfg).await?,
        grant.clone(),
        open_streams.clone(),
    );

    let result = run(
        &cfg,
        &mut accounts,
        &mut quotes,
        &mut trades,
        session(),
        &open_streams,
    )
    .await;
    let closed = sessions
        .close_session(with_deadline(session(), 10))
        .await?
        .into_inner();
    println!("CloseSession: closed={}", closed.closed);
    result
}

async fn run(
    cfg: &Config,
    accounts: &mut AccountServiceClient<Authed>,
    quotes: &mut QuoteServiceClient<Authed>,
    trades: &mut TradeServiceClient<Authed>,
    session: pb::SessionRef,
    open_streams: &OpenStreams,
) -> Result<(), Error> {
    let a = accounts
        .get_account(with_deadline(session.clone(), 10))
        .await?
        .into_inner();
    println!(
        "GetAccount: type={} balance={:?} equity={:?} leverage={:?}",
        a.account_type, a.balance, a.equity, a.leverage
    );
    let positions = accounts
        .list_positions(with_deadline(session.clone(), 10))
        .await?
        .into_inner()
        .positions;
    println!("ListPositions: {} open", positions.len());
    for p in positions.iter().take(5) {
        println!(
            "  {} {} {} {} @ {}",
            p.ticket, p.symbol, p.side, p.volume, p.open_price
        );
    }

    // Stream ticks. The stream id arrives in the initial metadata; the renewal task hands
    // each fresh grant to it, so the stream outlives the grant it was opened with.
    let resp = quotes
        .stream_ticks(pb::StreamTicksRequest {
            session_id: session.session_id.clone(),
            symbols: vec![cfg.symbol.clone()],
        })
        .await?;
    if let Some(id) = resp
        .metadata()
        .get("x-tickerall-stream-id")
        .and_then(|v| v.to_str().ok())
    {
        open_streams.lock().unwrap().push(id.to_owned());
    }
    let mut ticks = resp.into_inner();
    let until = Instant::now() + Duration::from_secs(cfg.stream_secs);
    let mut count = 0u64;
    while let Ok(Some(item)) = tokio::time::timeout_at(until.into(), ticks.next()).await {
        match item {
            Ok(t) => {
                count += 1;
                if cfg.print_ticks.map_or(true, |n| count <= n) {
                    println!(
                        "  tick #{} {} bid={:?} ask={:?}",
                        t.seq, t.symbol, t.bid, t.ask
                    );
                }
            }
            Err(e) => {
                println!("  tick stream ended: {:?} {}", e.code(), e.message());
                break;
            }
        }
    }
    drop(ticks);
    open_streams.lock().unwrap().clear();
    println!(
        "StreamTicks {}: {count} ticks in {}s",
        cfg.symbol, cfg.stream_secs
    );

    if std::env::var("DEMO_TRADE").as_deref() == Ok("1") {
        demo_trade(cfg, accounts, trades, session).await?;
    }
    Ok(())
}

/// DEMO ACCOUNTS ONLY: open 0.01 lot and close it again.
async fn demo_trade(
    cfg: &Config,
    accounts: &mut AccountServiceClient<Authed>,
    trades: &mut TradeServiceClient<Authed>,
    session: pb::SessionRef,
) -> Result<(), Error> {
    let a = accounts
        .get_account(with_deadline(session.clone(), 10))
        .await?
        .into_inner();
    if a.account_type != "Demo" {
        println!(
            "Demo trade skipped: the broker reports this account as {:?}, not \"Demo\"",
            a.account_type
        );
        return Ok(());
    }
    let o = trades
        .open_market(with_deadline(
            pb::OpenMarketRequest {
                session_id: session.session_id.clone(),
                symbol: cfg.symbol.clone(),
                buy: true,
                volume: 0.01,
                ..Default::default()
            },
            30,
        ))
        .await?
        .into_inner();
    println!(
        "OpenMarket: ok={} accepted={} ticket={:?} retcode={:?} detail={:?}",
        o.ok, o.accepted, o.position_ticket, o.retcode, o.detail
    );
    let (true, Some(ticket)) = (o.accepted, o.position_ticket) else {
        return Ok(());
    };
    let c = trades
        .close_position(with_deadline(
            pb::ClosePositionRequest {
                session_id: session.session_id.clone(),
                ticket,
                volume: None,
            },
            30,
        ))
        .await?
        .into_inner();
    println!(
        "ClosePosition: ok={} accepted={} detail={:?}",
        c.ok, c.accepted, c.detail
    );
    Ok(())
}
