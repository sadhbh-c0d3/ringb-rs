//! `RingB` ring buffer, `RingBStream` queue, and `SoftRingBStream`.
//!
//! Port of the synchronous and polling protocols from `ntringb.h`.

pub mod ringb;
pub mod softringb;

pub use ringb::{
    RingB, RingBReadPos, RingBStream, RingBStreamReader, RingBStreamWriter, RingBWritePos,
};
pub use softringb::SoftRingBStream;
