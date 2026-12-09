//! RingB is Lock-Free implementation of the Ring-Buffer.
//!
//! 1. Ring-Buffer is a FIFO queue if used as SPSC or MPSC.
//! 2. Can be used also as MPMC, however multiple-consumers will consume elements
//!    unordered, and also each element will be consumed by exactly one consumer.
//! 3. Can be used in asynchronious way (co-routine) by using poll functions.
//!
//! LICENSE
//! =======
//! The MIT License(MIT) Copyright(c) 2024, Sadhbh C0d3
//!
//! Permission is hereby granted, free of charge, to any person obtaining a copy of
//! this software and associated documentation files(the "Software"), to deal in
//! the Software without restriction, including without limitation the rights to
//! use, copy, modify, merge, publish, distribute, sublicense, and /or sell copies
//! of the Software, and to permit persons to whom the Software is furnished to do
//! so, subject to the following conditions :
//!
//! The above copyright notice and this permission notice shall be included in all
//! copies or substantial portions of the Software.
//!
//! THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
//! IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
//! FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT.IN NO EVENT SHALL THE
//! AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
//! LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
//! OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
//! SOFTWARE.

pub mod ringb;
#[cfg(feature = "softringb")]
pub mod softringb;

pub use ringb::{
    RingB, RingBReadPos, RingBStream, RingBStreamReader, RingBStreamWriter, RingBWritePos,
};

#[cfg(feature = "softringb")]
pub use softringb::SoftRingBStream;
