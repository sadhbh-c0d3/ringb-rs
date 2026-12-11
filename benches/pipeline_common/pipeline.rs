use std::thread;
use std::time::{Duration, Instant};

use ringb_rs::RingBStream;

#[derive(Clone, Copy, Debug, Default)]
pub struct PipelineItem {
    /// When the item was created.
    created: u64,
    /// When A wrote it to X.
    a_writes_x: u64,
    /// When B wrote it to Y.
    b_writes_y: u64,
    /// When C received it from Y.
    c_receive_from_y: u64,
}

pub fn pipeline_now(start: Instant) -> u64 {
    start.elapsed().as_nanos() as u64
}

#[derive(Clone, Copy, Debug)]
pub enum PipelineScenario {
    /// B reads X, then writes Y.
    ReadXThenWriteY,
    /// B begins writing Y, reads X, then commits Y.
    BeginWriteYThenReadX,
}

pub fn run_pipeline(scenario: PipelineScenario, n: usize) -> Vec<PipelineItem> {
    const CAPACITY: usize = 16;

    let x = RingBStream::<PipelineItem, CAPACITY>::new();
    let y = RingBStream::<PipelineItem, CAPACITY>::new();
    let start = Instant::now();

    let x_a = x.clone();
    let a = thread::spawn(move || unsafe {
        let mut w_x = x_a.writer();

        for _ in 0..n {
            let pos_x = w_x.begin_write(); // begin_write X
            let mut item = PipelineItem {
                created: 0,
                ..Default::default()
            };

            item.created = pipeline_now(start); // Initial timestamp (to measure how much taking timestamp itself costs)
            item.a_writes_x = pipeline_now(start); // A writes to X
            w_x.write_at(pos_x, item);
            w_x.commit_write(); // commit_write X
            thread::yield_now();
        }
    });

    let x_b = x.clone();
    let y_b = y.clone();
    let b = thread::spawn(move || {
        let mut r_x = x_b.reader();
        let mut w_y = y_b.writer();

        match scenario {
            PipelineScenario::ReadXThenWriteY => unsafe {
                for _ in 0..n {
                    // Scenario 1: read X, *then* write Y.
                    let pos_x = r_x.begin_read();
                    let mut item = r_x.read_at(pos_x);
                    r_x.commit_read();

                    let pos_y = w_y.begin_write();
                    item.b_writes_y = pipeline_now(start); // B writes to Y
                    w_y.write_at(pos_y, item);
                    w_y.commit_write();
                }
            },
            PipelineScenario::BeginWriteYThenReadX => unsafe {
                for _ in 0..n {
                    // Scenario 2: begin write Y, read X, then commit Y.
                    let pos_y = w_y.begin_write();
                    let pos_x = r_x.begin_read();
                    let mut item = r_x.read_at(pos_x);

                    item.b_writes_y = pipeline_now(start); // B writes to Y
                    w_y.write_at(pos_y, item);
                    w_y.commit_write();
                    r_x.commit_read();
                }
            },
        }
    });

    let y_c = y.clone();
    let c = thread::spawn(move || unsafe {
        let mut r_y = y_c.reader();
        let mut items = Vec::with_capacity(n);

        for _ in 0..n {
            let pos = r_y.begin_read();
            let mut item = r_y.read_at(pos);
            item.c_receive_from_y = pipeline_now(start); // C receive from Y
            r_y.commit_read();
            items.push(item);
        }

        items
    });

    a.join().unwrap();
    b.join().unwrap();
    c.join().unwrap()
}

/// Print pipeline latency percentiles (on an already-collected vec).
pub fn print_pipeline_percentiles(label: &str, timings: &mut [Duration]) {
    assert!(!timings.is_empty());
    timings.sort_unstable();

    let percentile = |p: f64| -> Duration {
        let rank = p * (timings.len() - 1) as f64;
        let lo = rank.floor() as usize;
        let hi = rank.ceil() as usize;

        if lo == hi {
            timings[lo]
        } else {
            let weight = rank - lo as f64;
            timings[lo].mul_f64(1.0 - weight) + timings[hi].mul_f64(weight)
        }
    };

    println!(
        "{label}: p5={:?} p25={:?} median={:?} p75={:?} p95={:?}",
        percentile(0.05),
        percentile(0.25),
        percentile(0.50),
        percentile(0.75),
        percentile(0.95),
    );
}

pub fn check_and_print_pipeline(name: &str, items: &[PipelineItem]) {
    assert!(!items.is_empty());

    for (i, item) in items.iter().enumerate() {
        assert!(
            item.created <= item.a_writes_x,
            "{name}: item {i}: created after A writes X: {item:?}"
        );
        assert!(
            item.a_writes_x <= item.b_writes_y,
            "{name}: item {i}: A writes X after B writes Y: {item:?}"
        );
        assert!(
            item.b_writes_y <= item.c_receive_from_y,
            "{name}: item {i}: B writes Y after C receives Y: {item:?}"
        );
    }

    println!("\n=== {name}: {} items ===", items.len());

    let mut created_to_a: Vec<Duration> = items
        .iter()
        .map(|item| Duration::from_nanos(item.a_writes_x - item.created))
        .collect();
    let mut a_to_b: Vec<Duration> = items
        .iter()
        .map(|item| Duration::from_nanos(item.b_writes_y - item.a_writes_x))
        .collect();
    let mut b_to_c: Vec<Duration> = items
        .iter()
        .map(|item| Duration::from_nanos(item.c_receive_from_y - item.b_writes_y))
        .collect();
    let mut end_to_end: Vec<Duration> = items
        .iter()
        .map(|item| Duration::from_nanos(item.c_receive_from_y - item.created))
        .collect();

    print_pipeline_percentiles("created -> A writes X", &mut created_to_a);
    print_pipeline_percentiles("A writes X -> B writes Y", &mut a_to_b);
    print_pipeline_percentiles("B writes Y -> C receives Y", &mut b_to_c);
    print_pipeline_percentiles("created -> C receives Y", &mut end_to_end);
}
