//! Writes one Vortex file to an object store.

use std::io;
use std::sync::Arc;

use beacon_plugin_sdk::datafusion::arrow::datatypes::SchemaRef;
use beacon_plugin_sdk::datafusion::error::Result;
use beacon_plugin_sdk::datafusion::execution::SendableRecordBatchStream;
use beacon_plugin_sdk::object_store::store::path::Path;
use beacon_plugin_sdk::object_store::store::{MultipartUpload, ObjectStore, ObjectStoreExt};
use futures::StreamExt;
use vortex::array::stream::ArrayStreamAdapter;
use vortex::arrow::ArrowSessionExt;
use vortex::buffer::ByteBuffer;
use vortex::error::vortex_err;
use vortex::file::WriteOptionsSessionExt;
use vortex::io::{IoBuf, VortexWrite};

use crate::session::{external, session};

/// The size of each part of an upload but the last.
const PART_SIZE: usize = 16 * 1024 * 1024;

/// A multipart upload that sends its parts in sequence, so it needs no Tokio runtime.
struct MultipartSink {
    upload: Box<dyn MultipartUpload>,
    buffer: Vec<u8>,
    part_size: usize,
}

impl MultipartSink {
    fn new(upload: Box<dyn MultipartUpload>, part_size: usize) -> Self {
        Self {
            upload,
            buffer: Vec::new(),
            part_size,
        }
    }

    async fn put_part(&mut self, part: Vec<u8>) -> io::Result<()> {
        self.upload
            .put_part(part.into())
            .await
            .map_err(io::Error::other)
    }
}

impl VortexWrite for MultipartSink {
    async fn write_all<B: IoBuf>(&mut self, buffer: B) -> io::Result<B> {
        self.buffer.extend_from_slice(buffer.as_slice());
        // Some stores need the same size for all parts but the last.
        while self.buffer.len() >= self.part_size {
            let rest = self.buffer.split_off(self.part_size);
            let part = std::mem::replace(&mut self.buffer, rest);
            self.put_part(part).await?;
        }
        Ok(buffer)
    }

    async fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }

    async fn shutdown(&mut self) -> io::Result<()> {
        if !self.buffer.is_empty() {
            let part = std::mem::take(&mut self.buffer);
            self.put_part(part).await?;
        }
        self.upload.complete().await.map_err(io::Error::other)?;
        Ok(())
    }
}

/// Writes `input` to one file at `path` and returns the row count.
///
/// Each item of `segments` becomes a metadata segment of the footer.
pub(crate) async fn write_file(
    store: Arc<dyn ObjectStore>,
    path: &Path,
    schema: SchemaRef,
    input: SendableRecordBatchStream,
    segments: Vec<(String, Vec<u8>)>,
) -> Result<u64> {
    let session = session();
    let dtype = session
        .arrow()
        .from_arrow_schema(&schema)
        .map_err(external)?;
    let arrays = input.map(move |batch| {
        let batch = batch.map_err(|error| vortex_err!("{error}"))?;
        session.arrow().from_arrow_record_batch(batch, &schema)
    });
    let mut options = session.write_options();
    for (key, bytes) in segments {
        options = options.with_metadata_segment(key, ByteBuffer::from(bytes));
    }
    let upload = store.put_multipart(path).await.map_err(external)?;
    let mut sink = MultipartSink::new(upload, PART_SIZE);
    let stream = ArrayStreamAdapter::new(dtype, arrays);
    let written = match options.write(&mut sink, stream).await {
        Ok(summary) => sink.shutdown().await.map(|()| summary.row_count()),
        Err(error) => Err(io::Error::other(error)),
    };
    match written {
        Ok(rows) => Ok(rows),
        Err(error) => {
            // An upload that is not complete leaves parts in the store.
            let _ = sink.upload.abort().await;
            Err(external(error))
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use beacon_plugin_sdk::object_store::store::{
        MultipartUpload, PutPayload, PutResult, Result, UploadPart,
    };
    use vortex::io::VortexWrite;

    use super::MultipartSink;
    use crate::testutil::block_on;

    /// An upload that records the size of each part.
    #[derive(Debug)]
    struct Parts(Arc<Mutex<Vec<usize>>>);

    #[async_trait::async_trait]
    impl MultipartUpload for Parts {
        fn put_part(&mut self, data: PutPayload) -> UploadPart {
            self.0.lock().unwrap().push(data.content_length());
            Box::pin(async { Ok(()) })
        }

        async fn complete(&mut self) -> Result<PutResult> {
            Ok(PutResult {
                e_tag: None,
                version: None,
            })
        }

        async fn abort(&mut self) -> Result<()> {
            Ok(())
        }
    }

    #[test]
    fn all_parts_but_the_last_have_the_part_size() {
        let sizes = Arc::new(Mutex::new(Vec::new()));
        let mut sink = MultipartSink::new(Box::new(Parts(Arc::clone(&sizes))), 4);
        block_on(async {
            sink.write_all(vec![0u8; 3]).await.unwrap();
            sink.write_all(vec![0u8; 7]).await.unwrap();
            sink.write_all(vec![0u8; 1]).await.unwrap();
            sink.shutdown().await.unwrap();
        });
        assert_eq!(*sizes.lock().unwrap(), [4, 4, 3]);
    }
}
