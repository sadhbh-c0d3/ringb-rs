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

use std::{println, thread};
use std::time::{Duration, Instant};

use ringb_rs::RingBStream;

mod common;
use common::pin_performance_core;

/// Number of slots in the ring; must be a power of two.
const CAPACITY: usize = 16;
/// Number of items the writer produces; the reader consumes all of them.
const ITEMS: usize = 16 * 1024 * 1024;

/// SPSC benchmark: one `RingBStreamWriter` + one `RingBStreamReader`.
///
/// Writer thread produces `ITEMS` items; reader thread consumes `ITEMS`.
/// Timing covers *only* the loops - nothing inside the loops except ring
/// begin / transfer / commit. `Instant::now()` is read immediately before the
/// loop and `elapsed()` immediately after.
fn main() {
    let stream = RingBStream::<u64, CAPACITY>::new();

    let reader_stream = stream.clone();
    let writer_stream = stream.clone();

    // Reader thread: own `RingBStreamReader` from `reader()`.
    let reader = thread::spawn(move || unsafe {
        pin_performance_core(1);

        let mut r = reader_stream.reader();

        let mut val = None;

        let start = Instant::now();
        for _ in 0..ITEMS {
            let pos = r.begin_read(); // begin_read()
            val = Some(r.read_at(pos)); // read into `val`
            r.commit_read(); // commit_read()
        }
        let elapsed = start.elapsed();

        std::hint::black_box(val);
        elapsed
    });

    // Writer thread: own `RingBStreamWriter` from `writer()`.
    let writer = thread::spawn(move || unsafe {
        pin_performance_core(2);

        let mut w = writer_stream.writer();

        let val: u64 = 42; // some value

        let start = Instant::now();
        for _ in 0..ITEMS {
            let pos = w.begin_write(); // begin_write()
            w.write_at(pos, val); // write `val`
            w.commit_write(); // commit_write()
        }
        start.elapsed()
    });

    let writer_elapsed: Duration = writer.join().unwrap();
    let reader_elapsed: Duration = reader.join().unwrap();

    println!("\n=== RingB Scenario: 2 Threads ===");
    report("writer", writer_elapsed);
    report("reader", reader_elapsed);
}

fn report(label: &str, elapsed: Duration) {
    let total_ns = elapsed.as_nanos();
    let per_item = total_ns as f64 / ITEMS as f64;
    println!("{label}: {ITEMS} items in {total_ns} ns total, {per_item:.2} ns/item",);
}
