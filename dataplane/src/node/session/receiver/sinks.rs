//! Where a receiver puts completed blocks: a buffer, a file, both or neither.
//! Synthetic objects can be larger than RAM, so they are checked in place instead.

use std::fs::File;
use std::os::unix::fs::FileExt;
use std::sync::Arc;

use tokio::sync::Mutex;

use crate::node::session::plan::BlockPlan;
use crate::node::session::synthetic::first_synthetic_mismatch;

#[derive(Clone, Default)]
pub(super) struct Sinks {
    buffer: Option<Arc<Mutex<Vec<u8>>>>,
    file: Option<Arc<Mutex<File>>>,
    /// Size of the object when the sender generates its bytes.
    synthetic: Option<u64>,
}

impl Sinks {
    pub(super) fn new(
        buffer: Option<Arc<Mutex<Vec<u8>>>>,
        file: Option<Arc<Mutex<File>>>,
        synthetic: Option<u64>,
    ) -> Self {
        Self {
            buffer,
            file,
            synthetic,
        }
    }

    /// Makes room for the whole object, and clears what an existing file holds.
    pub(super) async fn prepare(&self, object_len: usize) -> Result<(), String> {
        if let Some(expected) = self.synthetic
            && expected != object_len as u64
        {
            return Err(format!(
                "expected {expected} synthetic bytes, got {object_len}"
            ));
        }
        if let Some(sink) = &self.buffer {
            let mut buffer = sink.lock().await;
            if buffer.len() < object_len && !try_grow_sink_buffer(&mut buffer, object_len) {
                return Err(format!(
                    "failed to allocate {object_len} bytes for sink buffer"
                ));
            }
        }

        if let Some(sink) = &self.file {
            let file = sink.lock().await;
            file.set_len(0)
                .and_then(|()| file.set_len(object_len as u64))
                .map_err(|err| format!("failed to size sink file to {object_len} bytes: {err}"))?;
        }
        Ok(())
    }

    /// Writes one completed block. A block counts as complete only if this succeeds.
    pub(super) async fn write(
        &self,
        plan: BlockPlan,
        block_id: u64,
        payload: &[u8],
    ) -> Result<(), String> {
        let span = plan
            .block_span(block_id)
            .ok_or("invalid receiver block index")?;
        if payload.len() != span.len() {
            return Err(format!("decoded block {block_id} has the wrong length"));
        }
        if self.synthetic.is_some()
            && let Some(index) = first_synthetic_mismatch(span.offset(), payload)
        {
            return Err(format!(
                "synthetic payload mismatch at offset {}",
                span.offset() + index as u64
            ));
        }
        if let Some(sink) = &self.buffer {
            let mut buffer = sink.lock().await;
            let object_len = plan
                .total_bytes_usize()
                .ok_or("object is too large for the sink buffer")?;
            if buffer.len() < object_len && !try_grow_sink_buffer(&mut buffer, object_len) {
                return Err(format!(
                    "failed to grow sink buffer to {object_len} bytes for block {block_id}"
                ));
            }
            let start = span.offset() as usize;
            buffer[start..start + span.len()].copy_from_slice(payload);
        }

        if let Some(sink) = &self.file {
            sink.lock()
                .await
                .write_all_at(payload, span.offset())
                .map_err(|err| {
                    format!(
                        "failed to write block {block_id} to sink file at offset {}: {err}",
                        span.offset()
                    )
                })?;
        }
        Ok(())
    }
}

/// Grow `buf` to `len` zero bytes, returning false if the allocation fails.
///
/// An empty buffer (the normal case) is replaced by a zeroed allocation, which the allocator
/// serves with lazily zeroed pages instead of memsetting the whole object up front. A fresh
/// `try_reserve_exact` + `resize` would touch every page, so the fallible allocation is done
/// with `alloc_zeroed` directly so an allocation error can be reported to the caller.
fn try_grow_sink_buffer(buf: &mut Vec<u8>, len: usize) -> bool {
    if !buf.is_empty() {
        if buf.try_reserve_exact(len - buf.len()).is_err() {
            return false;
        }
        buf.resize(len, 0);
        return true;
    }
    if len == 0 {
        return true;
    }
    let Ok(layout) = std::alloc::Layout::array::<u8>(len) else {
        return false;
    };
    // SAFETY: `layout` has non-zero size; a non-null result is a `len`-byte allocation from the
    // global allocator with u8 alignment, fully initialized to zero, which is exactly what
    // `Vec<u8>::from_raw_parts(ptr, len, len)` requires.
    unsafe {
        let ptr = std::alloc::alloc_zeroed(layout);
        if ptr.is_null() {
            return false;
        }
        *buf = Vec::from_raw_parts(ptr, len, len);
    }
    true
}

#[cfg(test)]
mod tests {
    use std::io::Read;
    use std::sync::Arc;

    use tokio::sync::Mutex;

    use super::{Sinks, try_grow_sink_buffer};

    #[tokio::test]
    async fn preparing_a_file_clears_its_old_bytes() {
        let path = std::env::temp_dir().join(format!("nextmini-sink-{}", std::process::id()));
        std::fs::write(&path, [7; 9]).unwrap();
        let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
        let sinks = Sinks::new(None, Some(Arc::new(Mutex::new(file))), None);
        sinks.prepare(5).await.unwrap();
        let mut bytes = Vec::new();
        std::fs::File::open(&path)
            .and_then(|mut file| file.read_to_end(&mut bytes))
            .unwrap();
        std::fs::remove_file(&path).unwrap();
        assert_eq!(bytes, [0; 5]);
    }

    #[test]
    fn grows_empty_sink_buffer_with_zeroes() {
        let mut buf = Vec::new();
        assert!(try_grow_sink_buffer(&mut buf, 4096));
        assert_eq!(buf.len(), 4096);
        assert!(buf.iter().all(|byte| *byte == 0));
    }

    #[test]
    fn grows_populated_sink_buffer_preserving_contents() {
        let mut buf = vec![1, 2, 3];
        assert!(try_grow_sink_buffer(&mut buf, 6));
        assert_eq!(buf, vec![1, 2, 3, 0, 0, 0]);
    }

    #[test]
    fn rejects_impossible_sink_buffer_size() {
        let mut buf = Vec::new();
        assert!(!try_grow_sink_buffer(&mut buf, usize::MAX));
        assert!(buf.is_empty());
    }
}
