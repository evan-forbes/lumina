use std::error::Error;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use celestia_grpc::GrpcClient;
use celestia_grpc::TxConfig;
use celestia_types::nmt::Namespace;
use celestia_types::{AppVersion, Blob};
use clap::Parser;
use rand::Rng;
use tokio::signal;
use tokio::time;

#[derive(Parser, Debug)]
#[command(name = "latency-monitor-rs")]
#[command(about = "Monitor and measure transaction latency in Celestia networks")]
struct Args {
    #[arg(short = 'e', long, default_value = "localhost:9090", num_args = 1.., action = clap::ArgAction::Append)]
    grpc_endpoint: Vec<String>,

    #[arg(short = 'k', long)]
    keyring_dir: Option<PathBuf>, // ignored but kept for compat

    #[arg(short = 'a', long)]
    account: Option<String>, // ignored

    #[arg(short = 'p', long, env = "CELESTIA_PRIVATE_KEY")]
    private_key: Option<String>,

    #[arg(short = 'b', long, default_value_t = 1024)]
    blob_size: usize,

    #[arg(short = 'z', long, default_value_t = 1)]
    blob_size_min: usize,

    #[arg(short = 'n', long, default_value = "test")]
    namespace: String,

    #[arg(short = 'm', long)]
    disable_metrics: bool,

    #[arg(short = 'd', long, default_value = "4000ms")]
    submission_delay: String,

    #[arg(long, conflicts_with = "no_tls")]
    tls: bool,

    #[arg(long, alias = "insecure", conflicts_with = "tls")]
    no_tls: bool,

    #[arg(long, default_value_t = 500)]
    poll_interval_ms: u64,
}

#[derive(Debug, Clone)]
struct TxResult {
    submit_time: SystemTime,
    commit_time: SystemTime,
    latency: Duration,
    tx_hash: String,
    code: u32,
    height: i64,
    failed: bool,
    error_msg: String,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let args = Args::parse();

    // Parse duration
    let submission_delay = parse_duration::parse(&args.submission_delay)
        .map_err(|e| format!("Failed to parse submission delay: {}", e))?;

    if args.blob_size_min < 1 {
        return Err("minimum blob size must be at least 1 byte".into());
    }
    if args.blob_size < args.blob_size_min {
        return Err("maximum blob size must be greater than or equal to minimum blob size".into());
    }

    let private_key = args.private_key.as_ref().or_else(|| {
        // If keyring dir is provided, warn user
        if args.keyring_dir.is_some() {
             eprintln!("Warning: --keyring-dir is not supported in this Rust implementation. Please use --private-key or CELESTIA_PRIVATE_KEY env var.");
        }
        None
    });

    let Some(private_key) = private_key else {
        return Err("Private key is required (use --private-key or CELESTIA_PRIVATE_KEY)".into());
    };

    // Validate hex key
    if hex::decode(private_key).is_err() {
        return Err("Private key must be a valid hex string".into());
    }

    println!("Monitoring latency with min blob size: {} bytes, max blob size: {} bytes, submission delay: {:?}, namespace: {}",
        args.blob_size_min, args.blob_size, submission_delay, args.namespace);
    println!("Press Ctrl+C to stop\n");

    let mut client_builder = GrpcClient::builder();

    for mut grpc_endpoint in args.grpc_endpoint {
        // Strip existing scheme if flags enforce one
        if args.tls || args.no_tls {
            if let Some(stripped) = grpc_endpoint.strip_prefix("http://") {
                grpc_endpoint = stripped.to_string();
            } else if let Some(stripped) = grpc_endpoint.strip_prefix("https://") {
                grpc_endpoint = stripped.to_string();
            } else if let Some(stripped) = grpc_endpoint.strip_prefix("ws://") {
                grpc_endpoint = stripped.to_string();
            } else if let Some(stripped) = grpc_endpoint.strip_prefix("wss://") {
                grpc_endpoint = stripped.to_string();
            }
        }

        let grpc_url = if args.tls {
            format!("https://{}", grpc_endpoint)
        } else if args.no_tls {
            format!("http://{}", grpc_endpoint)
        } else if grpc_endpoint.contains("://") {
            grpc_endpoint
        } else {
            format!("http://{}", grpc_endpoint)
        };

        println!("Adding gRPC endpoint: {}", grpc_url);
        client_builder = client_builder.url(grpc_url);
    }

    let client = client_builder
        .private_key_hex(private_key)
        .build()
        .map_err(|e| format!("Failed to create client: {}", e))?;

    // Attempt to print address
    if let Some(addr) = client.get_account_address() {
        println!("Using account: {}", addr);
    }

    println!("Submitting transactions...");

    let results = Arc::new(Mutex::new(Vec::new()));
    let results_clone = results.clone();

    // Cancellation token
    let notify = Arc::new(tokio::sync::Notify::new());
    let notify_clone = notify.clone();

    let client = Arc::new(client);
    let namespace_str = args.namespace.clone();
    let disable_metrics = args.disable_metrics;

    let _handle = tokio::spawn(async move {
        let mut ticker = time::interval(submission_delay);
        // first tick is immediate

        let mut counter = 0;
        // We want to print stats periodically? Go tool: updateTicker every 10s.
        let mut update_interval = time::interval(Duration::from_secs(10));

        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    counter += 1;
                    let client = client.clone();
                    let results = results.clone();
                    let ns_str = namespace_str.clone();
                    let blob_min = args.blob_size_min;
                    let blob_max = args.blob_size;

                    tokio::spawn(async move {
                        // Create blob
                        let (size, data) = {
                            let mut rng = rand::thread_rng();
                            let size = if blob_max > blob_min {
                                rng.gen_range(blob_min..=blob_max)
                            } else {
                                blob_min
                            };

                            let mut data = vec![0u8; size];
                            rng.fill(&mut data[..]);
                            (size, data)
                        };

                        // Namespace
                        let mut ns_bytes = vec![0u8; 10];
                        let bytes = ns_str.as_bytes();
                        let len = bytes.len().min(10);
                        ns_bytes[..len].copy_from_slice(&bytes[..len]);

                        let namespace = match Namespace::new_v0(&ns_bytes) {
                            Ok(ns) => ns,
                            Err(e) => {
                                eprintln!("Failed to create namespace: {}", e);
                                return;
                            }
                        };

                        let blob = match Blob::new(namespace, data, None, AppVersion::latest()) {
                            Ok(b) => b,
                            Err(e) => {
                                eprintln!("Failed to create blob: {}", e);
                                return;
                            }
                        };

                        let submit_time = SystemTime::now();
                        let submit_time_local = time::Instant::now(); // For latency calculation

                        // Log submit (simulated, we don't have hash yet)
                        println!("[SUBMIT] (pending) size={} bytes time={}", size, humantime::format_rfc3339(submit_time).to_string().split('T').nth(1).unwrap_or(""));

                        // Submit
                        let tx_config = TxConfig::default()
                            .with_confirm_interval(args.poll_interval_ms);
                        
                        match client.submit_blobs(&[blob], tx_config).await {
                            Ok(tx_info) => {
                                let commit_time = SystemTime::now();
                                let commit_time_local = time::Instant::now();
                                let latency = commit_time_local.duration_since(submit_time_local);

                                println!("[CONFIRM] tx={} height={} latency={}ms",
                                    &tx_info.hash.to_string()[..16], tx_info.height, latency.as_millis());

                                if !disable_metrics {
                                    let mut guard = results.lock().unwrap();
                                    guard.push(TxResult {
                                        submit_time,
                                        commit_time,
                                        latency,
                                        tx_hash: tx_info.hash.to_string(),
                                        code: 0,
                                        height: tx_info.height.value() as i64,
                                        failed: false,
                                        error_msg: "".to_string(),
                                    });
                                }
                            }
                            Err(e) => {
                                let commit_time = SystemTime::now();
                                eprintln!("[FAILED] error={}", e);
                                if !disable_metrics {
                                    let mut guard = results.lock().unwrap();
                                    guard.push(TxResult {
                                        submit_time,
                                        commit_time,
                                        latency: Duration::ZERO,
                                        tx_hash: "".to_string(),
                                        code: 0, // Unknown code
                                        height: 0,
                                        failed: true,
                                        error_msg: e.to_string(),
                                    });
                                }
                            }
                        }
                    });
                }
                _ = update_interval.tick() => {
                    // Go tool prints "Transactions submitted: X"
                    println!("Transactions submitted: {}", counter);
                }
                _ = notify_clone.notified() => {
                    return;
                }
            }
        }
    });

    // Wait for Ctrl+C
    signal::ctrl_c().await?;
    notify.notify_one();

    // Wait a bit for pending tasks?
    // Go tool cancels context and writes results immediately.
    // We'll just write results.

    println!("\nStopping...");
    // handle.abort(); // Just let it finish loop iteration or stop

    if args.disable_metrics {
        return Ok(());
    }

    write_results(&*results_clone.lock().unwrap())?;

    Ok(())
}

fn write_results(results: &[TxResult]) -> Result<(), Box<dyn Error>> {
    let file = std::fs::File::create("latency_results.csv")?;
    let mut wtr = csv::Writer::from_writer(file);

    wtr.write_record(&[
        "Submit Time",
        "Commit Time",
        "Latency (ms)",
        "Tx Hash",
        "Height",
        "Code",
        "Failed",
        "Error",
    ])?;

    let mut total_latency = 0.0;
    let mut latencies = Vec::new();
    let mut success_count = 0;
    let mut failure_count = 0;
    let total_count = results.len();

    for result in results {
        let failed_str = if result.failed { "true" } else { "false" };
        let latency_ms = result.latency.as_millis() as f64;

        let latency_str = if !result.failed {
            total_latency += latency_ms;
            latencies.push(latency_ms);
            success_count += 1;
            format!("{:.2}", latency_ms)
        } else {
            failure_count += 1;
            "".to_string()
        };

        wtr.write_record(&[
            humantime::format_rfc3339(result.submit_time).to_string(),
            humantime::format_rfc3339(result.commit_time).to_string(),
            latency_str,
            result.tx_hash.clone(),
            result.height.to_string(),
            result.code.to_string(),
            failed_str.to_string(),
            result.error_msg.clone(),
        ])?;
    }
    wtr.flush()?;

    println!("\nTransaction Statistics:");
    println!("Total transactions: {}", total_count);
    let success_rate = if total_count > 0 {
        (success_count as f64 / total_count as f64) * 100.0
    } else {
        0.0
    };
    let failure_rate = if total_count > 0 {
        (failure_count as f64 / total_count as f64) * 100.0
    } else {
        0.0
    };
    println!("Successful: {} ({:.1}%)", success_count, success_rate);
    println!("Failed: {} ({:.1}%)", failure_count, failure_rate);

    if success_count > 0 {
        let mean = total_latency / success_count as f64;
        let mut variance = 0.0;
        for l in &latencies {
            let diff = l - mean;
            variance += diff * diff;
        }
        variance /= success_count as f64;
        let std_dev = variance.sqrt();

        println!("\nLatency Statistics (successful transactions only):");
        println!("Average latency: {:.2} ms", mean);
        println!("Standard deviation: {:.2} ms", std_dev);
    }
    println!("\nResults written to latency_results.csv");

    Ok(())
}
