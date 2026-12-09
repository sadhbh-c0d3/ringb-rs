// RingB is Lock-Free implementation of the Ring-Buffer.
//
// 1. Ring-Buffer is a FIFO queue if used as SPSC or MPSC.
// 2. Can be used also as MPMC, however multiple-consumers will consume elements
//    unordered, and also each element will be consumed by exactly one consumer.
// 3. Can be used in asynchronious way (co-routine) by using poll functions.
//
// LICENSE
// =======
// The MIT License(MIT) Copyright(c) 2024, Sadhbh C0d3
//
// Permission is hereby granted, free of charge, to any person obtaining a copy of
// this software and associated documentation files(the "Software"), to deal in
// the Software without restriction, including without limitation the rights to
// use, copy, modify, merge, publish, distribute, sublicense, and /or sell copies
// of the Software, and to permit persons to whom the Software is furnished to do
// so, subject to the following conditions :
//
// The above copyright notice and this permission notice shall be included in all
// copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT.IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.

use std::thread;
use std::time::{Duration, Instant};

use ringb_rs::RingBStream;

mod common;
use common::pin_performance_core;

/// Number of slots in the ring; must be a power of two.
const CAPACITY: usize = 16;
/// Total number of items produced (and consumed) across both writers.
const ITEMS: usize = 16*1024*1024;
/// Consumer threads.
const NUM_READERS: usize = 2;
/// Producer threads.
const NUM_WRITERS: usize = 2;

const _: () = assert!(
    ITEMS.is_multiple_of(NUM_READERS),
    "ITEMS must divide NUM_READERS"
);
const _: () = assert!(
    ITEMS.is_multiple_of(NUM_WRITERS),
    "ITEMS must divide NUM_WRITERS"
);

/// Four-thread MPMC benchmark: two `RingBStreamWriter`s + two `RingBStreamReader`s.
///
/// `ITEMS` total items are split evenly: each writer produces `ITEMS/NUM_WRITERS`,
/// each reader consumes `ITEMS/NUM_READERS`. Per-thread timing covers *only*
/// its loop - inside, just begin / transfer / commit. `Instant::now()` is read
/// immediately before the loop and `elapsed()` immediately after. All four
/// threads request Performance-core scheduling with distinct affinity tags;
/// `main` is not pinned.
fn main() {
    let stream = RingBStream::<u64, CAPACITY>::new();

    let items_per_reader = ITEMS / NUM_READERS;
    let items_per_writer = ITEMS / NUM_WRITERS;

    let mut readers = Vec::new();
    for id in 0..NUM_READERS {
        let reader_stream = stream.clone();
        readers.push(thread::spawn(move || unsafe {
            pin_performance_core(id as i32 + 1);

            let mut r = reader_stream.reader();

            let mut val = None;

            let start = Instant::now();
            for _ in 0..items_per_reader {
                let pos = r.begin_read(); // begin_read()
                val = Some(r.read_at(pos)); // read into `val`
                r.commit_read(); // commit_read()
            }
            let elapsed = start.elapsed();

            std::hint::black_box(val);
            elapsed
        }));
    }

    let mut writers = Vec::new();
    for id in 0..NUM_WRITERS {
        let writer_stream = stream.clone();
        writers.push(thread::spawn(move || unsafe {
            pin_performance_core(NUM_READERS as i32 + id as i32 + 1);

            let mut w = writer_stream.writer();

            let val: u64 = 42; // some value

            let start = Instant::now();
            for _ in 0..items_per_writer {
                let pos = w.begin_write(); // begin_write()
                w.write_at(pos, val); // write `val`
                w.commit_write(); // commit_write()
            }
            start.elapsed()
        }));
    }

    let reader_elapsed: Vec<Duration> = readers.into_iter().map(|h| h.join().unwrap()).collect();
    let writer_elapsed: Vec<Duration> = writers.into_iter().map(|h| h.join().unwrap()).collect();

    println!("\n=== RingB Scenario: 4 Threads ===");
    for (id, elapsed) in reader_elapsed.iter().enumerate() {
        report(&format!("reader{id}"), *elapsed, items_per_reader);
    }
    for (id, elapsed) in writer_elapsed.iter().enumerate() {
        report(&format!("writer{id}"), *elapsed, items_per_writer);
    }
}

fn report(label: &str, elapsed: Duration, items: usize) {
    let total_ns = elapsed.as_nanos();
    let per_item = total_ns as f64 / items as f64;
    println!("{label}: {items} items in {total_ns} ns total, {per_item:.2} ns/item");
}
