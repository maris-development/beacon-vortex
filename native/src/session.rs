//! The Vortex session of the plugin.

use std::any::Any;
use std::sync::{Arc, OnceLock};

use beacon_plugin_sdk::datafusion::arrow::datatypes::Schema;
use beacon_plugin_sdk::datafusion::error::{DataFusionError, Result};
use beacon_plugin_sdk::object_store::store::{ObjectMeta, ObjectStore};
use vortex::VortexSessionDefault;
use vortex::arrow::ArrowSessionExt;
use vortex::file::{OpenOptionsSessionExt, VortexFile};
use vortex::io::runtime::BlockingRuntime;
use vortex::io::runtime::current::CurrentThreadRuntime;
use vortex::io::session::RuntimeSessionExt;
use vortex::session::VortexSession;

use crate::types::plain_field;

/// The session and the worker threads that run its tasks.
struct Runtime {
    session: VortexSession,
    // The handle of the session holds a weak reference to the runtime.
    _runtime: CurrentThreadRuntime,
    _pool: Box<dyn Any + Send + Sync>,
}

static RUNTIME: OnceLock<Runtime> = OnceLock::new();

/// The session of the plugin. The first call starts the worker threads.
///
/// Beacon gives a file format no Tokio handle, so the session uses the Vortex runtime.
pub(crate) fn session() -> &'static VortexSession {
    let runtime = RUNTIME.get_or_init(|| {
        let runtime = CurrentThreadRuntime::new();
        let pool = runtime.new_pool();
        pool.set_workers_to_available_parallelism();
        Runtime {
            session: VortexSession::default().with_handle(runtime.handle()),
            _runtime: runtime,
            _pool: Box::new(pool),
        }
    });
    &runtime.session
}

/// Opens one file with its footer and its metadata segments.
pub(crate) async fn open_file(
    store: &Arc<dyn ObjectStore>,
    object: &ObjectMeta,
) -> Result<VortexFile> {
    session()
        .open_options()
        .with_file_size(object.size)
        .include_metadata()
        .open_object_store(store, object.location.clone())
        .await
        .map_err(external)
}

/// The Arrow schema of `file`, with plain types.
pub(crate) fn file_schema(file: &VortexFile) -> Result<Schema> {
    let schema = session()
        .arrow()
        .to_arrow_schema(file.dtype())
        .map_err(external)?;
    let fields: Vec<_> = schema.fields().iter().map(|f| plain_field(f)).collect();
    Ok(Schema::new(fields))
}

pub(crate) fn external(error: impl std::error::Error + Send + Sync + 'static) -> DataFusionError {
    DataFusionError::External(Box::new(error))
}
