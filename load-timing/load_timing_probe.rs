//! Times, phase by phase, what de's `sparql_http_overhead/inproc_ask`
//! benchmark does in each iteration: open a snapshot of an HDT file, answer
//! `ASK {}`, and drop the snapshot.
//!
//! Part of a temporary experiment. The load-timing workflow copies this file
//! into each checkout of de it compares, and builds it there as an example
//! with the `server` feature.
//!
//! ```text
//! load_timing_probe --hdt PATH [--mode snapshot|direct] [--server]
//!                   [--iterations N] [--warmup N] [--label TEXT] [--round N]
//! ```
//!
//! `snapshot` opens through `AggregateHdt::get_snapshot`, as the benchmark
//! does. `direct` calls `HdtAny::open_with_threshold`, which `get_snapshot`
//! calls, and drops the result: no store and no query. `--server` first
//! starts de's HTTP endpoint over the same store and sends it a few
//! requests, as the benchmark does before `inproc_ask`, so that the
//! endpoint's threads exist and have run.
//!
//! Prints one line of JSON: medians of each phase in microseconds, and per
//! iteration, the process's CPU time, page faults and context switches.

use de::hdt_any::HdtAny;
use de::serve::{HdtDirectory, ServerConfig, SparqlService};
use de::sparql::{AggregateHdt, parse_query, query_parsed_with_debug_plan};
use sparesults::{QueryResultsFormat, QueryResultsSerializer};
use spareval::QueryResults;
use std::fmt::Display;
use std::hint::black_box;
use std::io::{Read, Write, sink};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::time::Instant;

const BASE_IRI: &str = "http://localhost/query";
/// Clock ticks per second in /proc/self/stat (`getconf CLK_TCK`).
const TICKS_PER_SECOND: f64 = 100.0;

struct Options {
    hdt: PathBuf,
    mode: String,
    server: bool,
    iterations: usize,
    warmup: usize,
    label: String,
    round: usize,
}

fn fail(context: &str, error: impl Display) -> String {
    format!("{context}: {error}")
}

fn options() -> Result<Options, String> {
    let mut options = Options {
        hdt: PathBuf::new(),
        mode: "snapshot".to_owned(),
        server: false,
        iterations: 4000,
        warmup: 400,
        label: String::new(),
        round: 0,
    };
    let mut args = std::env::args().skip(1);
    while let Some(flag) = args.next() {
        if flag == "--server" {
            options.server = true;
            continue;
        }
        let value = args.next().ok_or_else(|| format!("{flag} needs a value"))?;
        match flag.as_str() {
            "--hdt" => options.hdt = PathBuf::from(value),
            "--mode" => options.mode = value,
            "--iterations" => options.iterations = value.parse().map_err(|e| fail(&flag, e))?,
            "--warmup" => options.warmup = value.parse().map_err(|e| fail(&flag, e))?,
            "--label" => options.label = value,
            "--round" => options.round = value.parse().map_err(|e| fail(&flag, e))?,
            _ => return Err(format!("unknown argument {flag}")),
        }
    }
    if options.hdt.as_os_str().is_empty() {
        return Err("--hdt is required".to_owned());
    }
    if options.iterations == 0 {
        return Err("--iterations must be positive".to_owned());
    }
    if options.mode != "snapshot" && options.mode != "direct" {
        return Err(format!("unknown mode {}", options.mode));
    }
    Ok(options)
}

/// The process's counters, from /proc: CPU time and page faults of all its
/// threads, and the context switches of the threads alive now.
#[derive(Clone, Copy, Default)]
struct Usage {
    user_ticks: u64,
    system_ticks: u64,
    minor_faults: u64,
    major_faults: u64,
    voluntary_switches: u64,
    involuntary_switches: u64,
    threads: u64,
}

fn usage() -> Usage {
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    // The fields after the command name, which is in parentheses, start at
    // field 3 of proc(5).
    let fields: Vec<u64> = stat
        .rsplit_once(')')
        .map(|(_, rest)| {
            rest.split_whitespace()
                .map(|f| f.parse().unwrap_or(0))
                .collect()
        })
        .unwrap_or_default();
    let field = |n: usize| fields.get(n - 3).copied().unwrap_or(0);
    let mut usage = Usage {
        minor_faults: field(10),
        major_faults: field(12),
        user_ticks: field(14),
        system_ticks: field(15),
        threads: field(20),
        ..Usage::default()
    };
    for task in std::fs::read_dir("/proc/self/task")
        .into_iter()
        .flatten()
        .flatten()
    {
        let status = std::fs::read_to_string(task.path().join("status")).unwrap_or_default();
        for line in status.lines() {
            if let Some(n) = line.strip_prefix("voluntary_ctxt_switches:") {
                usage.voluntary_switches += n.trim().parse::<u64>().unwrap_or(0);
            } else if let Some(n) = line.strip_prefix("nonvoluntary_ctxt_switches:") {
                usage.involuntary_switches += n.trim().parse::<u64>().unwrap_or(0);
            }
        }
    }
    usage
}

#[derive(Default)]
struct Phases {
    open: Vec<f64>,
    eval: Vec<f64>,
    drop: Vec<f64>,
    total: Vec<f64>,
}

impl Phases {
    fn push(&mut self, t: [Instant; 4]) {
        let micros = |a: Instant, b: Instant| (b - a).as_secs_f64() * 1e6;
        self.open.push(micros(t[0], t[1]));
        self.eval.push(micros(t[1], t[2]));
        self.drop.push(micros(t[2], t[3]));
        self.total.push(micros(t[0], t[3]));
    }
}

fn quantile(values: &[f64], q: f64) -> f64 {
    let mut sorted = values.to_vec();
    sorted.sort_by(f64::total_cmp);
    sorted[((sorted.len() - 1) as f64 * q).round() as usize]
}

fn start_server(store: &AggregateHdt, dir: &Path) -> Result<SocketAddr, String> {
    let service = SparqlService::new(HdtDirectory::with_store(store.clone(), dir));
    let server = de::serve::axum::spawn(service, "127.0.0.1:0", &ServerConfig::default())
        .map_err(|e| fail("starting the endpoint", e))?;
    let address = server.local_addrs()[0];
    // Dropping the server would shut it down.
    std::mem::forget(server);
    Ok(address)
}

fn ask_over_http(address: SocketAddr) -> Result<(), String> {
    let mut stream = TcpStream::connect(address).map_err(|e| fail("connecting", e))?;
    stream
        .write_all(
            b"GET /query?query=ASK%20%7B%7D HTTP/1.1\r\nHost: localhost\r\n\
              Accept: application/sparql-results+json\r\nConnection: close\r\n\r\n",
        )
        .map_err(|e| fail("sending a request", e))?;
    let mut response = Vec::new();
    stream
        .read_to_end(&mut response)
        .map_err(|e| fail("reading the response", e))?;
    if response.starts_with(b"HTTP/1.1 200") {
        Ok(())
    } else {
        let head = &response[..response.len().min(200)];
        Err(format!(
            "the endpoint answered {}",
            String::from_utf8_lossy(head)
        ))
    }
}

fn run(options: &Options) -> Result<(), String> {
    let hdt = options.hdt.to_string_lossy().into_owned();
    let store =
        AggregateHdt::new(std::slice::from_ref(&hdt)).map_err(|e| fail("opening the store", e))?;
    let ask = parse_query("ASK {}", BASE_IRI).map_err(|e| fail("parsing ASK {}", e))?;
    if options.server {
        let dir = options.hdt.parent().unwrap_or(Path::new("."));
        let address = start_server(&store, dir)?;
        for _ in 0..8 {
            ask_over_http(address)?;
        }
    }
    let snapshot_mode = options.mode == "snapshot";
    let iteration = || -> Result<[Instant; 4], String> {
        let t0 = Instant::now();
        if snapshot_mode {
            let snapshot = store
                .get_snapshot(None)
                .map_err(|e| fail("opening a snapshot", e))?;
            let t1 = Instant::now();
            let QueryResults::Boolean(value) = query_parsed_with_debug_plan(&ask, &snapshot, false)
                .map_err(|e| fail("ASK {}", e))?
            else {
                return Err("ASK gave something other than a boolean".to_owned());
            };
            QueryResultsSerializer::from_format(QueryResultsFormat::Json)
                .serialize_boolean_to_writer(sink(), value)
                .map_err(|e| fail("serializing the answer", e))?;
            let t2 = Instant::now();
            drop(snapshot);
            Ok([t0, t1, t2, Instant::now()])
        } else {
            let opened = HdtAny::open_with_threshold(&options.hdt, None)
                .map_err(|e| fail("opening the HDT", e))?;
            let t1 = Instant::now();
            black_box(&opened);
            drop(opened);
            Ok([t0, t1, t1, Instant::now()])
        }
    };
    for _ in 0..options.warmup {
        iteration()?;
    }
    let mut phases = Phases::default();
    phases.open.reserve(options.iterations);
    phases.eval.reserve(options.iterations);
    phases.drop.reserve(options.iterations);
    phases.total.reserve(options.iterations);
    let before = usage();
    for _ in 0..options.iterations {
        phases.push(iteration()?);
    }
    let after = usage();
    let n = options.iterations as f64;
    let per = |a: u64, b: u64| b.saturating_sub(a) as f64 / n;
    let ticks = |a: u64, b: u64| per(a, b) * 1e6 / TICKS_PER_SECOND;
    let total_mean = phases.total.iter().sum::<f64>() / n;
    println!(
        "{{\"probe\":\"de\",\"label\":{:?},\"round\":{},\"mode\":{:?},\"server\":{},\"n\":{},\
         \"open\":{:.2},\"eval\":{:.2},\"drop\":{:.2},\"total\":{:.2},\"total_mean\":{:.2},\
         \"total_p10\":{:.2},\"total_p90\":{:.2},\"user_us\":{:.2},\"sys_us\":{:.2},\
         \"minflt\":{:.3},\"majflt\":{:.3},\"vcsw\":{:.3},\"ivcsw\":{:.3},\"threads\":{}}}",
        options.label,
        options.round,
        options.mode,
        options.server,
        options.iterations,
        quantile(&phases.open, 0.5),
        quantile(&phases.eval, 0.5),
        quantile(&phases.drop, 0.5),
        quantile(&phases.total, 0.5),
        total_mean,
        quantile(&phases.total, 0.1),
        quantile(&phases.total, 0.9),
        ticks(before.user_ticks, after.user_ticks),
        ticks(before.system_ticks, after.system_ticks),
        per(before.minor_faults, after.minor_faults),
        per(before.major_faults, after.major_faults),
        per(before.voluntary_switches, after.voluntary_switches),
        per(before.involuntary_switches, after.involuntary_switches),
        after.threads,
    );
    Ok(())
}

fn main() {
    if let Err(error) = options().and_then(|options| run(&options)) {
        eprintln!("load_timing_probe: {error}");
        std::process::exit(1);
    }
}
