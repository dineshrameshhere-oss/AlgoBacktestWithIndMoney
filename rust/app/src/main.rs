use std::net::SocketAddr;

use chrono::NaiveDate;
use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(name = "bhav", version, about = "Rust-native streaming backtester")]
struct Args {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Start the local API and credential-entry page.
    Serve {
        #[arg(long, default_value = "127.0.0.1:8080")]
        listen: SocketAddr,
    },
    /// Sweep the Tradetron BB-futures variants over real INDstocks data.
    Backtest {
        #[arg(long)]
        start: String,
        #[arg(long)]
        end: String,
        #[arg(long, default_value_t = 500_000.0)]
        capital: f64,
        #[arg(long, default_value = "NSE_INDEX|Nifty 50")]
        underlying: String,
        #[arg(long)]
        token: Option<String>,
        /// Run only these variants (repeatable). Empty runs the full sweep.
        #[arg(long)]
        variant: Vec<String>,
        #[arg(long, default_value = "runs")]
        runs_dir: String,
        /// Transaction-cost scale: `corrected` (live NSE rate card) or `legacy` (the scale the
        /// deployed +519.75% headline was measured on).
        #[arg(long, default_value = "corrected")]
        cost_scale: String,
    },
    /// Sweep the 20 Enhanced BB-futures variants (research-backed, Tradetron-native).
    EnhancedSweep {
        #[arg(long)]
        start: String,
        #[arg(long)]
        end: String,
        #[arg(long, default_value_t = 10_000.0)]
        capital: f64,
        #[arg(long, default_value = "NSE_INDEX|Nifty 50")]
        underlying: String,
        #[arg(long)]
        token: Option<String>,
        #[arg(long, default_value = "runs")]
        runs_dir: String,
        /// Run only these variants (repeatable). Empty runs all.
        #[arg(long)]
        variant: Vec<String>,
        /// Transaction-cost scale: `corrected` (live NSE rate card) or `legacy` (the scale the
        /// deployed +519.75% headline was measured on).
        #[arg(long, default_value = "corrected")]
        cost_scale: String,
    },
    /// Backtest named strategy presets on the standard config (capital 10000, Nifty 50,
    /// IndMoney 2025-04-01..2026-10-29, corrected costs). Prefetches missing data first.
    Run {
        /// Preset names (see --list).
        strategies: Vec<String>,
        /// Fresh IndMoney token; overrides INDSTOCKS_TOKEN.
        #[arg(long)]
        token: Option<String>,
        /// Narrow the window (clamped to the IndMoney window).
        #[arg(long)]
        start: Option<String>,
        #[arg(long)]
        end: Option<String>,
        /// Print available preset names and exit.
        #[arg(long)]
        list: bool,
    },
    /// Compare two saved runs: daily P&L correlation and a 50/50 combined book.
    Compare {
        /// Path to the base run directory.
        #[arg(long)]
        base: String,
        /// Path to the fade run directory.
        #[arg(long)]
        fade: String,
        #[arg(long, default_value_t = 500_000.0)]
        capital: f64,
    },
    /// Dump every saved run's trades as JSONL (read-only; never re-runs a backtest).
    DumpTrades {
        /// Directory holding the per-variant run subdirectories.
        #[arg(long)]
        runs: String,
        /// Write to this file instead of stdout.
        #[arg(long)]
        out: Option<String>,
    },
    /// Print cached candles for one instrument/interval/date (read-only; no API calls).
    InspectCandles {
        /// Instrument identifier, e.g. NIFTY25JUN0524900CE.
        #[arg(long)]
        instrument: String,
        /// Interval, e.g. 1minute or 1day.
        #[arg(long, default_value = "1minute")]
        interval: String,
        /// Trading date, YYYY-MM-DD.
        #[arg(long)]
        date: String,
    },
    /// Backtest the independent Nifty proxy v2 strategy (Setup A + B, VIX regimes).
    ProxyV2 {
        #[arg(long)]
        start: String,
        #[arg(long)]
        end: String,
        #[arg(long, default_value_t = 500_000.0)]
        capital: f64,
        #[arg(long, default_value = "NSE_INDEX|Nifty 50")]
        underlying: String,
        #[arg(long)]
        token: Option<String>,
        #[arg(long, default_value = "runs")]
        runs_dir: String,
    },
    /// Backtest the long-only liquidity-sweep reversal on NIFTY options.
    LiquiditySweep {
        #[arg(long)]
        start: String,
        #[arg(long)]
        end: String,
        #[arg(long, default_value_t = 500_000.0)]
        capital: f64,
        #[arg(long, default_value = "NSE_INDEX|Nifty 50")]
        underlying: String,
        #[arg(long)]
        token: Option<String>,
        #[arg(long, default_value = "runs")]
        runs_dir: String,
    },
    /// Backtest Smart Risk's Liquidity Sweep + IFVG strategy (4 variants: spot/fut x 5m/1m).
    IfvgSweep {
        #[arg(long)]
        start: String,
        #[arg(long)]
        end: String,
        #[arg(long, default_value_t = 500_000.0)]
        capital: f64,
        #[arg(long, default_value = "NSE_INDEX|Nifty 50")]
        underlying: String,
        #[arg(long, default_value = "all")]
        variant: String,
        #[arg(long)]
        token: Option<String>,
        #[arg(long, default_value = "runs")]
        runs_dir: String,
    },
    /// Backtest 3 Tradetron-buildable approaches in parallel.
    TradetronSweep {
        #[arg(long)]
        start: String,
        #[arg(long)]
        end: String,
        #[arg(long, default_value_t = 10_000.0)]
        capital: f64,
        #[arg(long, default_value = "NSE_INDEX|Nifty 50")]
        underlying: String,
        #[arg(long)]
        token: Option<String>,
        #[arg(long, default_value = "runs")]
        runs_dir: String,
    },
    /// Backtest Hybrid Sweep + Trend (Approach A).
    HybridSweepTrend {
        #[arg(long)]
        start: String,
        #[arg(long)]
        end: String,
        #[arg(long, default_value_t = 10_000.0)]
        capital: f64,
        #[arg(long, default_value = "NSE_INDEX|Nifty 50")]
        underlying: String,
        #[arg(long)]
        token: Option<String>,
        #[arg(long, default_value = "runs")]
        runs_dir: String,
    },
    /// Backtest Mean Reversion + Vol Breakout (Approach B).
    MeanRevVolBreakout {
        #[arg(long)]
        start: String,
        #[arg(long)]
        end: String,
        #[arg(long, default_value_t = 10_000.0)]
        capital: f64,
        #[arg(long, default_value = "NSE_INDEX|Nifty 50")]
        underlying: String,
        #[arg(long)]
        token: Option<String>,
        #[arg(long, default_value = "runs")]
        runs_dir: String,
    },
    /// Backtest Multi-Timeframe Confluence (Approach C).
    MtFConfluence {
        #[arg(long)]
        start: String,
        #[arg(long)]
        end: String,
        #[arg(long, default_value_t = 10_000.0)]
        capital: f64,
        #[arg(long, default_value = "NSE_INDEX|Nifty 50")]
        underlying: String,
        #[arg(long)]
        token: Option<String>,
        #[arg(long, default_value = "runs")]
        runs_dir: String,
    },
    /// Backtest Enhanced BB+Pivot+ST (Approach D).
    EnhancedBbPivotSt {
        #[arg(long)]
        start: String,
        #[arg(long)]
        end: String,
        #[arg(long, default_value_t = 10_000.0)]
        capital: f64,
        #[arg(long, default_value = "NSE_INDEX|Nifty 50")]
        underlying: String,
        #[arg(long)]
        token: Option<String>,
        #[arg(long, default_value = "runs")]
        runs_dir: String,
        /// Preset name from `enhanced_pivot_st_variants` (repeatable). Empty runs them all.
        #[arg(long)]
        variant: Vec<String>,
        /// Transaction-cost scale: `corrected` (live NSE rate card) or `legacy` (the scale the
        /// deployed +519.75% headline was measured on).
        #[arg(long, default_value = "corrected")]
        cost_scale: String,
    },
    /// Run all 4 new approaches in parallel.
    AllNewApproaches {
        #[arg(long)]
        start: String,
        #[arg(long)]
        end: String,
        #[arg(long, default_value_t = 10_000.0)]
        capital: f64,
        #[arg(long, default_value = "NSE_INDEX|Nifty 50")]
        underlying: String,
        #[arg(long)]
        token: Option<String>,
        #[arg(long, default_value = "runs")]
        runs_dir: String,
    },
    /// Run volume-confirmed structure breakout families in parallel (MFI/OBV/HHLL).
    VolumeStructure {
        #[arg(long)]
        start: String,
        #[arg(long)]
        end: String,
        #[arg(long, default_value_t = 10_000.0)]
        capital: f64,
        #[arg(long, default_value = "NSE_INDEX|Nifty 50")]
        underlying: String,
        #[arg(long)]
        token: Option<String>,
        #[arg(long, default_value = "runs")]
        runs_dir: String,
    },
    /// Run the 3 new non-BB indicator combinations in parallel.
    NewCombos {
        #[arg(long)]
        start: String,
        #[arg(long)]
        end: String,
        #[arg(long, default_value_t = 10_000.0)]
        capital: f64,
        #[arg(long, default_value = "NSE_INDEX|Nifty 50")]
        underlying: String,
        #[arg(long)]
        token: Option<String>,
        #[arg(long, default_value = "runs")]
        runs_dir: String,
    },
    /// Run BB exit-profile + MTF scaling tune variants in parallel.
    TuneSweep {
        #[arg(long)]
        start: String,
        #[arg(long)]
        end: String,
        #[arg(long, default_value_t = 10_000.0)]
        capital: f64,
        #[arg(long, default_value = "NSE_INDEX|Nifty 50")]
        underlying: String,
        #[arg(long)]
        token: Option<String>,
        #[arg(long, default_value = "runs")]
        runs_dir: String,
    },
    /// Run all 24 viral fast scalper variants with flat ₹10 brokerage and 80-100 premium band.
    FastScalpSweep {
        #[arg(long)]
        start: String,
        #[arg(long)]
        end: String,
        #[arg(long, default_value_t = 10_000.0)]
        capital: f64,
        #[arg(long, default_value = "NSE_INDEX|Nifty 50")]
        underlying: String,
        #[arg(long)]
        token: Option<String>,
        #[arg(long, default_value = "runs")]
        runs_dir: String,
    },
}

fn parse_cost_scale(value: &str) -> Result<bhav_app::CostScale, String> {
    match value {
        "corrected" => Ok(bhav_app::CostScale::Corrected),
        "legacy" => Ok(bhav_app::CostScale::Legacy),
        other => Err(format!("unknown --cost-scale {other:?} (use corrected|legacy)").into()),
    }
}

/// `run` is one async fn holding every subcommand, so its future is huge; unoptimized builds
/// overflow the default main-thread stack (1 MB on Windows) just polling it. Run it on a big stack.
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let worker = std::thread::Builder::new()
        .stack_size(256 * 1024 * 1024)
        .spawn(|| -> Result<(), String> {
            tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .map_err(|error| error.to_string())?
                .block_on(run())
                .map_err(|error| error.to_string())
        })?;
    worker.join().map_err(|_| "worker thread panicked".to_owned())??;
    Ok(())
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    match Args::parse().command {
        Command::Serve { listen } => {
            if !listen.ip().is_loopback() {
                return Err("Bhav refuses to bind outside loopback; use a local address such as 127.0.0.1:8080".into());
            }
            let listener = tokio::net::TcpListener::bind(listen).await?;
            println!("Bhav is listening at http://{}", listener.local_addr()?);
            axum::serve(
                listener,
                bhav_app::router(bhav_app::AppState::from_env().await),
            )
            .await?;
        }
        Command::Backtest {
            start,
            end,
            capital,
            underlying,
            token,
            variant,
            runs_dir,
            cost_scale,
        } => {
            let token = token
                .or_else(|| std::env::var("INDSTOCKS_TOKEN").ok())
                .ok_or("pass --token or set INDSTOCKS_TOKEN")?;
            let start = NaiveDate::parse_from_str(&start, "%Y-%m-%d")?;
            let end = NaiveDate::parse_from_str(&end, "%Y-%m-%d")?;
            let mut variants = bhav_app::default_bb_futures_variants();
            if !variant.is_empty() {
                variants.retain(|candidate| variant.iter().any(|name| name == &candidate.name));
                if variants.is_empty() {
                    return Err(format!("no variant matched: {}", variant.join(", ")).into());
                }
            }
            let outcomes = bhav_app::run_bb_futures_sweep_with_cost(
                &token,
                start,
                end,
                capital,
                &underlying,
                &variants,
                runs_dir.into(),
                parse_cost_scale(&cost_scale)?,
            )
            .await?;
            println!("\nRanked by total return:");
            for (index, outcome) in outcomes.iter().enumerate() {
                println!(
                    "{:>2}. {:<12} return {:>8.2}%  dd {:>6.2}%  pf {:>5}  win {:>5.1}%  trades {}",
                    index + 1,
                    outcome.name,
                    outcome.total_return_pct,
                    outcome.max_drawdown_pct,
                    outcome
                        .profit_factor
                        .map(|value| format!("{value:.2}"))
                        .unwrap_or_else(|| "inf".into()),
                    outcome.win_rate_pct,
                    outcome.total_trades,
                );
            }
        }
        Command::EnhancedSweep {
            start,
            end,
            capital,
            underlying,
            token,
            runs_dir,
            variant,
            cost_scale,
        } => {
            let token = token
                .or_else(|| std::env::var("INDSTOCKS_TOKEN").ok())
                .ok_or("pass --token or set INDSTOCKS_TOKEN")?;
            let start = NaiveDate::parse_from_str(&start, "%Y-%m-%d")?;
            let end = NaiveDate::parse_from_str(&end, "%Y-%m-%d")?;
            let mut variants = bhav_app::enhanced_variants::enhanced_bb_futures_variants();
            if !variant.is_empty() {
                variants.retain(|candidate| variant.iter().any(|name| name == &candidate.name));
                if variants.is_empty() {
                    return Err(format!("no variant matched: {}", variant.join(", ")).into());
                }
            }
            println!("Running {} enhanced variants...", variants.len());
            let outcomes = bhav_app::run_bb_futures_sweep_with_cost(
                &token,
                start,
                end,
                capital,
                &underlying,
                &variants,
                runs_dir.into(),
                parse_cost_scale(&cost_scale)?,
            )
            .await?;
            println!("\nEnhanced Variants Ranked by Total Return:");
            for (index, outcome) in outcomes.iter().enumerate() {
                println!(
                    "{:>2}. {:<28} return {:>8.2}%  dd {:>6.2}%  pf {:>5}  win {:>5.1}%  trades {}",
                    index + 1,
                    outcome.name,
                    outcome.total_return_pct,
                    outcome.max_drawdown_pct,
                    outcome
                        .profit_factor
                        .map(|value| format!("{value:.2}"))
                        .unwrap_or_else(|| "inf".into()),
                    outcome.win_rate_pct,
                    outcome.total_trades,
                );
            }
        }
        Command::Run {
            strategies,
            token,
            start,
            end,
            list,
        } => {
            if list {
                for name in bhav_app::run::strategy_names() {
                    println!("{name}");
                }
                return Ok(());
            }
            if strategies.is_empty() {
                return Err("pass at least one strategy name, or --list".into());
            }
            let parse = |value: Option<String>| {
                value
                    .map(|text| NaiveDate::parse_from_str(&text, "%Y-%m-%d"))
                    .transpose()
            };
            let (start, end) = (parse(start)?, parse(end)?);
            let outcomes = bhav_app::run::run_strategies(&strategies, token.as_deref(), start, end).await?;
            for outcome in outcomes {
                println!(
                    "{:<32} return {:>8.2}%  dd {:>6.2}%  pf {:>5}  win {:>5.1}%  trades {}  -> {}",
                    outcome.name,
                    outcome.total_return_pct,
                    outcome.max_drawdown_pct,
                    outcome
                        .profit_factor
                        .map(|value| format!("{value:.2}"))
                        .unwrap_or_else(|| "inf".into()),
                    outcome.win_rate_pct,
                    outcome.total_trades,
                    outcome.result_path,
                );
            }
        }
        Command::DumpTrades { runs, out } => {
            let out = out.map(std::path::PathBuf::from);
            let count = bhav_app::dump_trades(&std::path::PathBuf::from(runs), out.as_ref())?;
            eprintln!("wrote {count} trades");
        }
        Command::InspectCandles {
            instrument,
            interval,
            date,
        } => {
            let date = NaiveDate::parse_from_str(&date, "%Y-%m-%d")?;
            let candles = bhav_app::inspect_cached_candles(&instrument, &interval, date).await?;
            for candle in candles {
                println!(
                    "{} o={} h={} l={} c={} v={}",
                    candle.timestamp_utc.to_rfc3339(),
                    candle.open,
                    candle.high,
                    candle.low,
                    candle.close,
                    candle.volume
                );
            }
        }
        Command::Compare {
            base,
            fade,
            capital,
        } => {
            let report = bhav_app::compare_saved_runs(&base, &fade, capital)?;
            println!("overlapping days: {}", report.days);
            println!("daily P&L correlation: {:.3}", report.correlation);
            println!("base return:     {:>7.2}%  sharpe {:>5.2}", report.base_return_pct, report.base_sharpe);
            println!("fade return:     {:>7.2}%  sharpe {:>5.2}", report.fade_return_pct, report.fade_sharpe);
            println!("50/50 combined:  {:>7.2}%", report.combined_return_pct);
            println!("combined max DD: {:>7.2}%", report.combined_max_drawdown_pct);
            println!("combined Sharpe: {:>7.2}", report.combined_sharpe);
        }
        Command::ProxyV2 {
            start,
            end,
            capital,
            underlying,
            token,
            runs_dir,
        } => {
            let token = token
                .or_else(|| std::env::var("INDSTOCKS_TOKEN").ok())
                .ok_or("pass --token or set INDSTOCKS_TOKEN")?;
            let start = NaiveDate::parse_from_str(&start, "%Y-%m-%d")?;
            let end = NaiveDate::parse_from_str(&end, "%Y-%m-%d")?;
            let outcome = bhav_app::run_proxy_v2_backtest(
                &token,
                start,
                end,
                capital,
                &underlying,
                runs_dir.into(),
            )
            .await?;
            println!(
                "\nproxy_v2 return {:.2}%  dd {:.2}%  pf {}  win {:.1}%  trades {}",
                outcome.total_return_pct,
                outcome.max_drawdown_pct,
                outcome
                    .profit_factor
                    .map(|value| format!("{value:.2}"))
                    .unwrap_or_else(|| "inf".into()),
                outcome.win_rate_pct,
                outcome.total_trades,
            );
        }
        Command::LiquiditySweep {
            start,
            end,
            capital,
            underlying,
            token,
            runs_dir,
        } => {
            let token = token
                .or_else(|| std::env::var("INDSTOCKS_TOKEN").ok())
                .ok_or("pass --token or set INDSTOCKS_TOKEN")?;
            let start = NaiveDate::parse_from_str(&start, "%Y-%m-%d")?;
            let end = NaiveDate::parse_from_str(&end, "%Y-%m-%d")?;
            let outcome = bhav_app::run_liquidity_sweep_backtest(
                &token,
                start,
                end,
                capital,
                &underlying,
                runs_dir.into(),
            )
            .await?;
            println!(
                "\nliquidity_sweep return {:.2}%  dd {:.2}%  pf {}  win {:.1}%  trades {}",
                outcome.total_return_pct,
                outcome.max_drawdown_pct,
                outcome
                    .profit_factor
                    .map(|value| format!("{value:.2}"))
                    .unwrap_or_else(|| "inf".into()),
                outcome.win_rate_pct,
                outcome.total_trades,
            );
        }
        Command::IfvgSweep {
            start,
            end,
            capital,
            underlying,
            variant,
            token,
            runs_dir,
        } => {
            let token = token
                .or_else(|| std::env::var("INDSTOCKS_TOKEN").ok())
                .ok_or("pass --token or set INDSTOCKS_TOKEN")?;
            let start = NaiveDate::parse_from_str(&start, "%Y-%m-%d")?;
            let end = NaiveDate::parse_from_str(&end, "%Y-%m-%d")?;
            let variants = bhav_app::IfvgVariant::parse(&variant)?;
            let outcomes = bhav_app::run_ifvg_sweep_parallel(
                &token,
                start,
                end,
                capital,
                &underlying,
                &variants,
                runs_dir.into(),
            )
            .await?;
            println!("\nIFVG Sweep ranked by total return:");
            for (index, outcome) in outcomes.iter().enumerate() {
                println!(
                    "{:>2}. {:<14} return {:>7.2}%  dd {:>6.2}%  pf {:>5}  win {:>5.1}%  trades {}",
                    index + 1,
                    outcome.name,
                    outcome.total_return_pct,
                    outcome.max_drawdown_pct,
                    outcome
                        .profit_factor
                        .map(|value| format!("{value:.2}"))
                        .unwrap_or_else(|| "inf".into()),
                    outcome.win_rate_pct,
                    outcome.total_trades,
                );
            }
        }
        Command::TradetronSweep {
            start,
            end,
            capital,
            underlying,
            token,
            runs_dir,
        } => {
            let token = token
                .or_else(|| std::env::var("INDSTOCKS_TOKEN").ok())
                .ok_or("pass --token or set INDSTOCKS_TOKEN")?;
            let start = NaiveDate::parse_from_str(&start, "%Y-%m-%d")?;
            let end = NaiveDate::parse_from_str(&end, "%Y-%m-%d")?;
            let outcomes = bhav_app::run_tradetron_sweep_parallel(
                &token,
                start,
                end,
                capital,
                &underlying,
                runs_dir.into(),
            )
            .await?;
            println!("\nTradetron-buildable approaches ranked by total return:");
            for (index, outcome) in outcomes.iter().enumerate() {
                println!(
                    "{:>2}. {:<18} return {:>7.2}%  dd {:>6.2}%  pf {:>5}  win {:>5.1}%  trades {}",
                    index + 1,
                    outcome.name,
                    outcome.total_return_pct,
                    outcome.max_drawdown_pct,
                    outcome
                        .profit_factor
                        .map(|value| format!("{value:.2}"))
                        .unwrap_or_else(|| "inf".into()),
                    outcome.win_rate_pct,
                    outcome.total_trades,
                );
            }
        }
        Command::HybridSweepTrend {
            start,
            end,
            capital,
            underlying,
            token,
            runs_dir,
        } => {
            let token = token
                .or_else(|| std::env::var("INDSTOCKS_TOKEN").ok())
                .ok_or("pass --token or set INDSTOCKS_TOKEN")?;
            let start = NaiveDate::parse_from_str(&start, "%Y-%m-%d")?;
            let end = NaiveDate::parse_from_str(&end, "%Y-%m-%d")?;
            let outcome = bhav_app::run_hybrid_sweep_trend_backtest(
                &token,
                start,
                end,
                capital,
                &underlying,
                runs_dir.into(),
            )
            .await?;
            println!(
                "\nhybrid_sweep_trend return {:.2}%  dd {:.2}%  pf {}  win {:.1}%  trades {}",
                outcome.total_return_pct,
                outcome.max_drawdown_pct,
                outcome
                    .profit_factor
                    .map(|value| format!("{value:.2}"))
                    .unwrap_or_else(|| "inf".into()),
                outcome.win_rate_pct,
                outcome.total_trades,
            );
        }
        Command::MeanRevVolBreakout {
            start,
            end,
            capital,
            underlying,
            token,
            runs_dir,
        } => {
            let token = token
                .or_else(|| std::env::var("INDSTOCKS_TOKEN").ok())
                .ok_or("pass --token or set INDSTOCKS_TOKEN")?;
            let start = NaiveDate::parse_from_str(&start, "%Y-%m-%d")?;
            let end = NaiveDate::parse_from_str(&end, "%Y-%m-%d")?;
            let outcome = bhav_app::run_mean_rev_vol_breakout_backtest(
                &token,
                start,
                end,
                capital,
                &underlying,
                runs_dir.into(),
            )
            .await?;
            println!(
                "\nmean_rev_vol_breakout return {:.2}%  dd {:.2}%  pf {}  win {:.1}%  trades {}",
                outcome.total_return_pct,
                outcome.max_drawdown_pct,
                outcome
                    .profit_factor
                    .map(|value| format!("{value:.2}"))
                    .unwrap_or_else(|| "inf".into()),
                outcome.win_rate_pct,
                outcome.total_trades,
            );
        }
        Command::MtFConfluence {
            start,
            end,
            capital,
            underlying,
            token,
            runs_dir,
        } => {
            let token = token
                .or_else(|| std::env::var("INDSTOCKS_TOKEN").ok())
                .ok_or("pass --token or set INDSTOCKS_TOKEN")?;
            let start = NaiveDate::parse_from_str(&start, "%Y-%m-%d")?;
            let end = NaiveDate::parse_from_str(&end, "%Y-%m-%d")?;
            let outcome = bhav_app::run_mtf_confluence_backtest(
                &token,
                start,
                end,
                capital,
                &underlying,
                runs_dir.into(),
            )
            .await?;
            println!(
                "\nmtf_confluence return {:.2}%  dd {:.2}%  pf {}  win {:.1}%  trades {}",
                outcome.total_return_pct,
                outcome.max_drawdown_pct,
                outcome
                    .profit_factor
                    .map(|value| format!("{value:.2}"))
                    .unwrap_or_else(|| "inf".into()),
                outcome.win_rate_pct,
                outcome.total_trades,
            );
        }
        Command::EnhancedBbPivotSt {
            start,
            end,
            capital,
            underlying,
            token,
            runs_dir,
            variant,
            cost_scale,
        } => {
            let token = token
                .or_else(|| std::env::var("INDSTOCKS_TOKEN").ok())
                .ok_or("pass --token or set INDSTOCKS_TOKEN")?;
            let start = NaiveDate::parse_from_str(&start, "%Y-%m-%d")?;
            let end = NaiveDate::parse_from_str(&end, "%Y-%m-%d")?;
            let cost_scale = parse_cost_scale(&cost_scale)?;
            let presets = bhav_app::enhanced_variants::enhanced_pivot_st_variants();
            let selected = if variant.is_empty() {
                presets
            } else {
                presets
                    .into_iter()
                    .filter(|preset| variant.iter().any(|name| name == preset.name))
                    .collect::<Vec<_>>()
            };
            if selected.is_empty() {
                return Err("no --variant matched an enhanced_pivot_st preset".into());
            }
            for preset in selected {
                let outcome = bhav_app::run_enhanced_bb_pivot_st_backtest(
                    &token,
                    start,
                    end,
                    capital,
                    &underlying,
                    runs_dir.clone().into(),
                    preset.params,
                    preset.name,
                    cost_scale,
                )
                .await?;
                println!(
                    "\n{} return {:.2}%  dd {:.2}%  pf {}  win {:.1}%  trades {}",
                    outcome.name,
                    outcome.total_return_pct,
                    outcome.max_drawdown_pct,
                    outcome
                        .profit_factor
                        .map(|value| format!("{value:.2}"))
                        .unwrap_or_else(|| "inf".into()),
                    outcome.win_rate_pct,
                    outcome.total_trades,
                );
            }
        }
        Command::AllNewApproaches {
            start,
            end,
            capital,
            underlying,
            token,
            runs_dir,
        } => {
            let token = token
                .or_else(|| std::env::var("INDSTOCKS_TOKEN").ok())
                .ok_or("pass --token or set INDSTOCKS_TOKEN")?;
            let start = NaiveDate::parse_from_str(&start, "%Y-%m-%d")?;
            let end = NaiveDate::parse_from_str(&end, "%Y-%m-%d")?;
            let outcomes = bhav_app::run_all_new_approaches_parallel(
                &token,
                start,
                end,
                capital,
                &underlying,
                runs_dir.into(),
            )
            .await?;
            println!("\nAll 4 new approaches ranked by total return:");
            for (index, outcome) in outcomes.iter().enumerate() {
                println!(
                    "{:>2}. {:<22} return {:>7.2}%  dd {:>6.2}%  pf {:>5}  win {:>5.1}%  trades {}",
                    index + 1,
                    outcome.name,
                    outcome.total_return_pct,
                    outcome.max_drawdown_pct,
                    outcome
                        .profit_factor
                        .map(|value| format!("{value:.2}"))
                        .unwrap_or_else(|| "inf".into()),
                    outcome.win_rate_pct,
                    outcome.total_trades,
                );
            }
        }
        Command::VolumeStructure {
            start,
            end,
            capital,
            underlying,
            token,
            runs_dir,
        } => {
            let token = token
                .or_else(|| std::env::var("INDSTOCKS_TOKEN").ok())
                .ok_or("pass --token or set INDSTOCKS_TOKEN")?;
            let start = NaiveDate::parse_from_str(&start, "%Y-%m-%d")?;
            let end = NaiveDate::parse_from_str(&end, "%Y-%m-%d")?;
            let outcomes = bhav_app::run_volume_structure_parallel(
                &token,
                start,
                end,
                capital,
                &underlying,
                runs_dir.into(),
            )
            .await?;
            println!("\nVolume-structure families ranked by total return:");
            for (index, outcome) in outcomes.iter().enumerate() {
                println!(
                    "{:>2}. {:<22} return {:>7.2}%  dd {:>6.2}%  pf {:>5}  win {:>5.1}%  trades {}",
                    index + 1,
                    outcome.name,
                    outcome.total_return_pct,
                    outcome.max_drawdown_pct,
                    outcome
                        .profit_factor
                        .map(|v| format!("{v:.2}"))
                        .unwrap_or_else(|| "inf".into()),
                    outcome.win_rate_pct,
                    outcome.total_trades
                );
            }
        }
        Command::NewCombos {
            start,
            end,
            capital,
            underlying,
            token,
            runs_dir,
        } => {
            let token = token
                .or_else(|| std::env::var("INDSTOCKS_TOKEN").ok())
                .ok_or("pass --token or set INDSTOCKS_TOKEN")?;
            let start = NaiveDate::parse_from_str(&start, "%Y-%m-%d")?;
            let end = NaiveDate::parse_from_str(&end, "%Y-%m-%d")?;
            let outcomes = bhav_app::run_new_combos_parallel(
                &token,
                start,
                end,
                capital,
                &underlying,
                runs_dir.into(),
            )
            .await?;
            println!("\nNew indicator combos ranked by total return:");
            for (index, outcome) in outcomes.iter().enumerate() {
                println!(
                    "{:>2}. {:<22} return {:>7.2}%  dd {:>6.2}%  pf {:>5}  win {:>5.1}%  trades {}",
                    index + 1,
                    outcome.name,
                    outcome.total_return_pct,
                    outcome.max_drawdown_pct,
                    outcome
                        .profit_factor
                        .map(|value| format!("{value:.2}"))
                        .unwrap_or_else(|| "inf".into()),
                    outcome.win_rate_pct,
                    outcome.total_trades,
                );
            }
        }
        Command::TuneSweep { .. } => {
            return Err("TuneSweep command not yet implemented".into());
        }
        Command::FastScalpSweep {
            start,
            end,
            capital,
            underlying,
            token,
            runs_dir,
        } => {
            let token = token
                .or_else(|| std::env::var("INDSTOCKS_TOKEN").ok())
                .ok_or("pass --token or set INDSTOCKS_TOKEN")?;
            let start = NaiveDate::parse_from_str(&start, "%Y-%m-%d")?;
            let end = NaiveDate::parse_from_str(&end, "%Y-%m-%d")?;
            let outcomes = bhav_app::run_fast_scalp_sweep(
                &token, start, end, capital, &underlying, runs_dir.into(),
            )
            .await?;
            println!("\nFast scalp sweep ranked by total return:");
            for (index, outcome) in outcomes.iter().enumerate() {
                println!(
                    "{:>2}. {:<20} return {:>7.2}%  dd {:>6.2}%  pf {:>5}  win {:>5.1}%  trades {}",
                    index + 1,
                    outcome.name,
                    outcome.total_return_pct,
                    outcome.max_drawdown_pct,
                    outcome
                        .profit_factor
                        .map(|value| format!("{value:.2}"))
                        .unwrap_or_else(|| "inf".into()),
                    outcome.win_rate_pct,
                    outcome.total_trades,
                );
            }
        }
    }
    Ok(())
}
