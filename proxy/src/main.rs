use kyber_proxy::auth::Auth;
use kyber_proxy::feed::{
    run_change_feed, ChangeFeedHandle, FeedCmd, FeedMode, FeedModeArg,
};
use kyber_proxy::pool::{ExecutorPool, IvmOwner};
use kyber_proxy::server::serve;
use kyber_proxy::state::CoordinatorState;
use std::process;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};

struct Config {
    pg_url: String,
    listen: String,
    executors: usize,
    recycle_after: u64,
    mode: FeedModeArg,
    ivm: bool,
}

fn usage() -> &'static str {
    "Usage: kyber-proxy --pg <postgres_url> [--listen <addr>] [--executors <N>] [--recycle-after <N>] [--mode <auto|ring|logical>]\n\
     \n\
     Options:\n\
       --pg <url>             PostgreSQL connection URL (or KYBER_PG_URL env)\n\
       --listen <addr>        TCP listen address (default: 127.0.0.1:6433)\n\
       --executors <N>        Parallel executor pool size (default: 8)\n\
       --recycle-after <N>    Recycle each executor connection after N queries (default: 5000)\n\
       --mode <mode>          Change feed mode: auto, ring, or logical (default: auto)\n\
       --ivm                  Maintain eligible aggregates, DISTINCT, and 2-table INNER JOINs by Z-Set IVM on the ring\n\
                              (experimental: a commit made while a view registers can be missed)\n\
       -h, --help             Show this help message\n\
     \n\
     Every client signs in as a Postgres user of the --pg database, and Postgres checks its password.\n\
     The proxy takes passwords in the clear and has no TLS, so it listens on a loopback address only."
}

fn parse_args() -> Result<Config, String> {
    let mut pg_url = std::env::var("KYBER_PG_URL").ok();
    let mut listen = "127.0.0.1:6433".to_string();
    let mut executors: usize = 8;
    let mut recycle_after: u64 = 5000;
    let mut mode = FeedModeArg::Auto;
    let mut ivm = false;

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "-h" | "--help" => {
                println!("{}", usage());
                process::exit(0);
            }
            "--pg" => {
                pg_url = Some(args.next().ok_or("--pg requires a value")?);
            }
            "--listen" => {
                listen = args.next().ok_or("--listen requires a value")?;
            }
            "--executors" => {
                let raw = args.next().ok_or("--executors requires a value")?;
                executors = raw
                    .parse::<usize>()
                    .map_err(|_| format!("invalid --executors value: {raw}"))?;
                if executors == 0 {
                    return Err("--executors must be >= 1".to_string());
                }
            }
            "--recycle-after" => {
                let raw = args.next().ok_or("--recycle-after requires a value")?;
                recycle_after = raw
                    .parse::<u64>()
                    .map_err(|_| format!("invalid --recycle-after value: {raw}"))?;
            }
            "--mode" => {
                let raw = args.next().ok_or("--mode requires a value")?;
                mode = FeedModeArg::parse(&raw)?;
            }
            "--ivm" => {
                ivm = true;
            }
            other => {
                return Err(format!("unknown argument: {other}\n\n{}", usage()));
            }
        }
    }

    let pg_url = pg_url.ok_or_else(|| format!("missing required --pg <url>\n\n{}", usage()))?;
    Ok(Config {
        pg_url,
        listen,
        executors,
        recycle_after,
        mode,
        ivm,
    })
}

#[tokio::main]
async fn main() {
    let cfg = match parse_args() {
        Ok(c) => c,
        Err(e) => {
            eprintln!("error: {e}");
            process::exit(2);
        }
    };

    let auth = match Auth::new(&cfg.pg_url).await {
        Ok(a) => Arc::new(a),
        Err(e) => {
            eprintln!("[kyber-proxy] {e}");
            process::exit(1);
        }
    };

    let (rerun_tx, rerun_rx) = mpsc::unbounded_channel::<i64>();
    let state = CoordinatorState::new(rerun_tx);

    // Start the unified ChangeFeed (auto-detects Gear 2 Ring vs Gear 1 Logical).
    let (feed_cmd_tx, feed_cmd_rx) = mpsc::unbounded_channel::<FeedCmd>();
    let (ready_tx, ready_rx) = oneshot::channel();
    {
        let pg_url = cfg.pg_url.clone();
        let state = Arc::clone(&state);
        let requested_mode = cfg.mode;
        tokio::spawn(async move {
            run_change_feed(pg_url, requested_mode, state, feed_cmd_rx, Some(ready_tx)).await;
        });
    }

    let start_info = match ready_rx.await {
        Ok(Ok(info)) => info,
        Ok(Err(e)) => {
            eprintln!("[kyber-proxy] failed to initialize change feed: {e}");
            process::exit(1);
        }
        Err(_) => {
            eprintln!("[kyber-proxy] change feed exited during startup");
            process::exit(1);
        }
    };

    let feed = match start_info.mode {
        FeedMode::Ring => ChangeFeedHandle::new_ring(),
        FeedMode::Logical => ChangeFeedHandle::new_logical(feed_cmd_tx),
    };

    // Start the ephemeral parallel executor pool (plus dedicated IVM runner in Gear 2 Ring mode).
    let pool = ExecutorPool::start(
        cfg.pg_url.clone(),
        cfg.executors,
        cfg.recycle_after,
        Arc::clone(&state),
        feed.clone(),
        rerun_rx,
        cfg.ivm.then(|| IvmOwner(auth.own_user.clone())),
    );

    let listener = match TcpListener::bind(&cfg.listen).await {
        Ok(l) => l,
        Err(e) => {
            eprintln!("[kyber-proxy] failed to bind {}: {e}", cfg.listen);
            process::exit(1);
        }
    };
    match listener.local_addr() {
        Ok(addr) if addr.ip().is_loopback() => {}
        Ok(addr) => {
            eprintln!(
                "[kyber-proxy] refusing to listen on {addr}: clients send their passwords in the clear, and kyber-proxy has no TLS, so it listens on a loopback address only"
            );
            process::exit(2);
        }
        Err(e) => {
            eprintln!("[kyber-proxy] failed to read the listen address: {e}");
            process::exit(1);
        }
    }

    eprintln!(
        "[kyber-proxy] listening on {} (mode={}, executors={}, recycle_after={})",
        listener.local_addr().unwrap(),
        start_info.mode.as_str(),
        cfg.executors,
        cfg.recycle_after
    );

    tokio::select! {
        res = serve(listener, auth, state, pool, feed) => {
            if let Err(e) = res {
                eprintln!("[kyber-proxy] accept loop error: {e}");
                process::exit(1);
            }
        }
        _ = tokio::signal::ctrl_c() => {
            eprintln!("[kyber-proxy] shutting down");
        }
    }
}
