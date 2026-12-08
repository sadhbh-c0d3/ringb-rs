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

use pipeline_common::pipeline::{check_and_print_pipeline, run_pipeline, PipelineScenario};

mod pipeline_common;

fn main() {
    const N: usize = 16*1024*1024;

    let scenario1 = run_pipeline(PipelineScenario::ReadXThenWriteY, N);
    check_and_print_pipeline("Pipeline Scenario 1: read X then write Y", &scenario1);

    let scenario2 = run_pipeline(PipelineScenario::BeginWriteYThenReadX, N);
    check_and_print_pipeline("Pipeline Scenario 2: begin write Y, read X, commit Y", &scenario2);
}
