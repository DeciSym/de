//! Times loads of an HDT file through hdt's hybrid cache, as de opens one
//! for each query, and the drops that follow.
//!
//! Part of a temporary experiment. The load-timing workflow builds one copy
//! of this program per hdt commit it compares.
//!
//! ```text
//! hdt-probe --hdt PATH [--pool] [--iterations N] [--warmup N]
//!           [--label TEXT] [--round N]
//! ```
//!
//! `--pool` first starts rayon's global pool and gives each of its threads
//! some work, as de starts the pool when it opens a snapshot, so that the
//! process has idle threads that have run on other CPUs.
//!
//! Prints one line of JSON: medians of each phase in microseconds, and per
//! iteration, the process's CPU time, page faults and context switches.

use rayon::prelude::*;
use std::fmt::Display;
use std::hint::black_box;
use std::path::PathBuf;
use std::time::{Duration, Instant};

/// Clock ticks per second in /proc/self/stat (`getconf CLK_TCK`).
const TICKS_PER_SECOND: f64 = 100.0;

struct Options {
    hdt: PathBuf,
    pool: bool,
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
        pool: false,
        iterations: 4000,
        warmup: 400,
        label: String::new(),
        round: 0,
    };
    let mut args = std::env::args().skip(1);
    while let Some(flag) = args.next() {
        if flag == "--pool" {
            options.pool = true;
            continue;
        }
        let value = args.next().ok_or_else(|| format!("{flag} needs a value"))?;
        match flag.as_str() {
            "--hdt" => options.hdt = PathBuf::from(value),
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
        .map(|(_, rest)| rest.split_whitespace().map(|f| f.parse().unwrap_or(0)).collect())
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
    for task in std::fs::read_dir("/proc/self/task").into_iter().flatten().flatten() {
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

fn quantile(values: &[f64], q: f64) -> f64 {
    let mut sorted = values.to_vec();
    sorted.sort_by(f64::total_cmp);
    sorted[((sorted.len() - 1) as f64 * q).round() as usize]
}

fn spin(duration: Duration) {
    let until = Instant::now() + duration;
    while Instant::now() < until {
        std::hint::spin_loop();
    }
}

fn run(options: &Options) -> Result<(), String> {
    if options.pool {
        // More work than threads, so that every thread in the pool runs.
        (0..16 * rayon::current_num_threads())
            .into_par_iter()
            .for_each(|_| spin(Duration::from_micros(200)));
    }
    let path = options.hdt.as_path();
    let iteration = || -> Result<[Instant; 3], String> {
        let t0 = Instant::now();
        let hdt = hdt::Hdt::new_hybrid_cache(path).map_err(|e| fail("opening the HDT", e))?;
        let t1 = Instant::now();
        black_box(&hdt);
        drop(hdt);
        Ok([t0, t1, Instant::now()])
    };
    for _ in 0..options.warmup {
        iteration()?;
    }
    let mut open = Vec::with_capacity(options.iterations);
    let mut drops = Vec::with_capacity(options.iterations);
    let mut total = Vec::with_capacity(options.iterations);
    let micros = |a: Instant, b: Instant| (b - a).as_secs_f64() * 1e6;
    let before = usage();
    for _ in 0..options.iterations {
        let [t0, t1, t2] = iteration()?;
        open.push(micros(t0, t1));
        drops.push(micros(t1, t2));
        total.push(micros(t0, t2));
    }
    let after = usage();
    let n = options.iterations as f64;
    let per = |a: u64, b: u64| b.saturating_sub(a) as f64 / n;
    let ticks = |a: u64, b: u64| per(a, b) * 1e6 / TICKS_PER_SECOND;
    let total_mean = total.iter().sum::<f64>() / n;
    println!(
        "{{\"probe\":\"hdt\",\"label\":{:?},\"round\":{},\"mode\":{:?},\"server\":false,\"n\":{},\
         \"open\":{:.2},\"eval\":0,\"drop\":{:.2},\"total\":{:.2},\"total_mean\":{:.2},\
         \"total_p10\":{:.2},\"total_p90\":{:.2},\"user_us\":{:.2},\"sys_us\":{:.2},\
         \"minflt\":{:.3},\"majflt\":{:.3},\"vcsw\":{:.3},\"ivcsw\":{:.3},\"threads\":{}}}",
        options.label,
        options.round,
        if options.pool { "pool" } else { "plain" },
        options.iterations,
        quantile(&open, 0.5),
        quantile(&drops, 0.5),
        quantile(&total, 0.5),
        total_mean,
        quantile(&total, 0.1),
        quantile(&total, 0.9),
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
        eprintln!("hdt-probe: {error}");
        std::process::exit(1);
    }
}
