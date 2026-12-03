use crate::error::SlateDBError;
use crate::manifest::store::FenceableManifest;
use crate::{CloseReason, ErrorKind, RowEntry, VersionedManifest};
use futures::future::BoxFuture;
use object_store::path::Path;
use std::error::Error;
use std::fmt::{Display, Formatter};
use std::future::Future;
use std::ops::{Bound, Range, RangeFrom};
use std::sync::Arc;
use std::time::Duration;

pub(crate) mod slatedb;
#[cfg(test)]
pub(crate) mod test_utils;
pub(crate) mod wal_disabled;

pub use crate::wal::slatedb::iterator::SlateDbWalIterator;
pub use crate::wal::slatedb::reader::{
    SlateDbWalReader, SlateDbWalReaderBuilder, SlateDbWalReaderOptions,
};

/// A range of WAL File IDs
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WalFileRange(pub Bound<u64>, pub Bound<u64>);

impl From<Range<u64>> for WalFileRange {
    fn from(range: Range<u64>) -> Self {
        WalFileRange(Bound::Included(range.start), Bound::Excluded(range.end))
    }
}

impl From<RangeFrom<u64>> for WalFileRange {
    fn from(range: RangeFrom<u64>) -> Self {
        WalFileRange(Bound::Included(range.start), Bound::Unbounded)
    }
}

impl TryFrom<WalFileRange> for Range<u64> {
    type Error = ();

    fn try_from(range: WalFileRange) -> Result<Self, Self::Error> {
        match (range.0, range.1) {
            (Bound::Included(start), Bound::Excluded(end)) => Ok(start..end),
            _ => Err(()),
        }
    }
}

/// Defines the types of errors that can be returned by WAL implementations.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum WalError {
    /// The WAL writer was fenced
    Fenced,
    /// A WalIterator observed that the tail of the WAL was truncated while iterating.
    WalTruncated(u64),
    /// Operation against wal after it was closed
    Closed,
    /// WAL is unavailable, e.g. due to an I/O error or error in the backing storage system
    Unavailable(Arc<dyn Error + Sync + Send + 'static>),
    /// WAL implementation detected invalid data/corruption
    DataError(Arc<dyn Error + Sync + Send + 'static>),
    /// Indicates that the WAL is in some unexpected/unrecoverable state.
    InternalError(Arc<dyn Error + Sync + Send + 'static>),
}

impl Display for WalError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            WalError::Fenced => write!(f, "WAL writer was fenced"),
            WalError::WalTruncated(wal_id) => write!(f, "WAL was truncated at file {}", *wal_id),
            WalError::Closed => write!(f, "WAL is closed"),
            WalError::Unavailable(source) => write!(f, "WAL is unavailable: {source}"),
            WalError::DataError(source) => write!(f, "WAL data error: {source}"),
            WalError::InternalError(source) => write!(f, "WAL internal error: {source}"),
        }
    }
}

impl Error for WalError {}

/// The writer's manifest after fencing. Created by calling [`ManifestFencer::fence`]
pub struct WriterManifest {
    manifest: FenceableManifest,
}

impl From<WriterManifest> for FenceableManifest {
    fn from(manifest: WriterManifest) -> Self {
        manifest.manifest
    }
}

impl From<FenceableManifest> for WriterManifest {
    fn from(manifest: FenceableManifest) -> Self {
        WriterManifest { manifest }
    }
}

impl WriterManifest {
    /// Returns the current manifest.
    pub fn manifest(&self) -> VersionedManifest {
        let (id, manifest) = self.manifest.manifest();
        VersionedManifest::from_manifest(id, manifest.clone())
    }

    /// Returns the WAL ID up to which SlateDB has guaranteed to have stored all data in the
    /// LSM tree.
    pub fn replay_after_wal_id(&self) -> u64 {
        self.manifest().core().replay_after_wal_id
    }

    /// Returns the writer's epoch
    pub fn epoch(&self) -> u64 {
        self.manifest().writer_epoch()
    }

    /// Refreshes the manifest and checks that this writer still owns its epoch.
    /// [`WriterInit::fence_and_init`] implementations can call this during WAL fencing.
    /// SlateDB also validates epoch ownership after WAL replay, before opening the database.
    pub async fn refresh(&mut self) -> Result<(), WalError> {
        self.manifest.refresh().await?;
        Ok(())
    }
}

/// The result returned by [`WriterInit::fence_and_init`]
pub struct WriterInitResult<I: WalIterator, W: WalWriter> {
    /// An iterator that returns writes that must be replayed before starting SlateDB to recover
    /// data from the WAL.
    pub replay_iterator: I,
    /// The WAL writer that will be used to append new writes to the WAL
    pub wal_writer: W,
}

/// API for fencing and initializing a new WAL writer for use by [`crate::db::Db`]. SlateDB requires
/// WAL implementations to execute a fencing protocol that guarantees (1) that earlier writers no
/// longer write to the db and (2) all rows present in the WAL but not in the LSM tree (L0 and
/// sorted runs) are recovered.
///
/// Every [`crate::db::Db`] instance is assigned a unique `u64` epoch. The epoch is assigned when
/// fencing the Manifest. A given Db instance writes both the WAL and its Manifest (e.g. with new
/// SSTs) independently. The fencing protocol that yields epoch E must ensure that:
/// (1) After the first write to the Manifest with epoch E, there are no further writes to either
///     the Manifest or WAL with epoch E' < E
/// (2) After the first write to the WAL with epoch E, there are no further writes to either the
///     Manifest or WAL with epoch E' < E
/// (3) All rows from the WAL from writers with epoch E' < E that are not present in L0/SRs are
///     replayed before serving reads/writes.
///
/// `[WriterInit::fence_and_init]` is responsible for
/// (1) Fencing the WAL such that no writers with an epoch earlier than [`WriterManifest::epoch`]
/// (2) Constructing a [`WalWriter`] instance that the writer uses to append new WAL entries.
/// (3) Resolving the end of the WAL and constructing a [`WalReplayIterator`] that returns all
///     rows in WAL files between [`WriterManifest::replay_after_wal_id`] (exclusive) and the
///     current end of the WAL.
pub trait WriterInit: Send + Sync + 'static {
    /// The iterator type that replays the WAL.
    type Iterator: WalIterator;
    /// The writer type that appends to the WAL.
    type Writer: WalWriter;

    /// Fences the WAL and returns a [`WriterInitResult`] with a [`WalWriter`] and
    /// [`WalReplayIterator`] used to recover writes that have not yet been flushed to the tree.
    fn fence_and_init(
        &self,
        manifest: &mut WriterManifest,
    ) -> impl Future<Output = Result<WriterInitResult<Self::Iterator, Self::Writer>, WalError>> + Send;
}

/// Describes the current status of the WAL
#[derive(Debug, Clone)]
pub struct WalStatus {
    /// Set to Some if the WAL has permanently shut down, along with the reason. The reason should
    /// be [`WalError::Closed`] on a normal shutdown, and some other [`WalError`] variant on
    /// failure.
    pub closed_reason: Option<WalError>,
    /// The estimated in-memory bytes used by the WAL to buffer unflushed writes.
    pub estimated_bytes: usize,
    /// The id of the last WAL file that was durably flushed
    pub last_flushed_wal_id: u64,
    /// The last sequence number that was durably flushed
    pub last_flushed_seq: Option<u64>,
    /// The number of writes currently buffered
    #[allow(dead_code)]
    pub buffered_wal_entries_count: usize,
}

/// An event emitted by a [`WalWriter`] to subscribers.
#[derive(Debug, Clone)]
pub enum WalEvent {
    /// Emitted when a WAL file is durably flushed to storage. On receipt of this event, SlateDB
    /// advances the durable sequence number and notifies durability waiters.
    WalFlushed(WalStatus),
    /// Emitted when the WAL has closed with the final wal status containing the closed reason
    WalClosed(WalStatus),
}

/// A listener that's called back on WAL events.
pub type WalStatusListener = Arc<dyn Fn(WalEvent) + Send + Sync + 'static>;

/// An observer that can read the current [`WalStatus`] and subscribe to event callbacks.
pub trait WalObserver: Send + Sync + 'static {
    /// Returns the current [`WalStatus`].
    fn status(&self) -> Result<WalStatus, WalStatus>;

    /// Adds a listener that subscribes to event callbacks.
    fn subscribe(&self, listener: WalStatusListener) -> Result<(), WalError>;
}

pub type FlushResultFuture = BoxFuture<'static, Result<(), WalError>>;

/// The result of [`WalWriter::flush`].
pub struct WalFlushResult {
    /// The ID of the last WAL file that the flush includes.
    pub wal_id: u64,
    /// Completes when the flush is durable, or returns the flush error.
    pub completion: FlushResultFuture,
}

/// The WAL's write API. Used by SlateDB to append new WAL writes. Is returned by
/// [`WalWriterInit::fence_and_init_writer`].
///
/// Each call to [`WalWriter::append`] takes a single SlateDB write batch, where all rows share
/// the same sequence number ([`RowEntry::seq`]). [`WalWriter`] (optionally accumulates/buffers
/// rows and) writes consecutive write batches into consecutive WAL Files, where each WAL File
/// contains some rows from the total sequence of rows. Specifically:
/// - WAL Files must have a total order and each WAL File must have a u64 id that is greater than
///   all earlier WAL Files.
/// - Reading WAL Files in order should yield rows in sequence order.
/// - The writes in a given write batch must be written to WAL files atomically. That is, a
///   [`WalIterator`] should either observe all the writes with a given sequence number or none
///   of them.
pub trait WalWriter: Send {
    /// Append a write batch to the WAL.
    fn append(
        &mut self,
        write_batch: &[RowEntry],
    ) -> impl Future<Output = Result<(), WalError>> + Send;

    /// Triggers a flush of all appended write batches to durable storage. Returns the ID of
    /// the last WAL file that the flush includes. This method does not wait for the upload.
    /// If there is nothing to flush, the ID is the ID of the previous WAL file.
    ///
    /// The returned ID must obey these rules:
    /// - Rows appended before the call are in WAL files with this ID or a lower ID.
    /// - Rows appended after the call go to WAL files with a higher ID.
    /// - The ID is not lower than the ID of a previous call or [`WalStatus::last_flushed_wal_id`].
    /// - After the upload, [`WalObserver::status`] shows this ID or a higher ID as the last
    ///   flushed WAL file. If the upload fails, the WAL closes with an error.
    /// - Each WAL file that a flush uploads contains at least one row.
    fn flush(&mut self) -> impl Future<Output = Result<WalFlushResult, WalError>> + Send;

    /// Requests a flush of all appended write batches to durable storage without a WAL file ID.
    /// This method does not wait for the upload.
    ///
    /// Unlike [`WalWriter::flush`], an implementation does not need to cut a WAL file before
    /// returning. It may defer the cut until the flush runs so writes appended in the meantime
    /// join the same WAL file.
    ///
    /// The returned future completes when all rows appended before the call are durable, or
    /// returns the flush error.
    fn request_flush(&mut self) -> impl Future<Output = Result<FlushResultFuture, WalError>> + Send
    where
        Self: Send,
    {
        async move { Ok(self.flush().await?.completion) }
    }

    /// Returns true if the WAL implementation wants to request that the current in-memory
    /// writes be flushed to a new l0. WAL implementations can use this to (1) bound the range
    /// of writes that need to be replayed when SlateDB restarts, and (2) push data to L0s earlier
    /// so that it's available to readers, which poll the latest manifest.
    ///
    /// ## Arguments
    /// - `replay_after_wal_id`: The WAL ID used as the replay point for the last memtable
    ///   that was flushed to L0
    fn should_flush_memtable(&self, _replay_after_wal_id: u64) -> bool {
        false
    }

    /// Returns a `WalObserver` for reading [`WalStatus`] and subscribing to events.
    fn observer(&self) -> Box<dyn WalObserver>;

    /// Returns the current `WalStatus`. If the [`WalWriter`] has failed, then returns Err with the
    /// final [`WalStatus`] and the reason for the failure in [`WalStatus::closed_reason`]. This
    /// allows callers to observe the final status after the [`WalWriter`] has shut down, e.g. to
    /// read the last flushed wal file or sequence number.
    fn status(&self) -> Result<WalStatus, WalStatus>;

    /// Close the `WalWriter` and release resources
    fn close(&mut self) -> impl Future<Output = Result<(), WalError>> + Send;
}

/// Rows returned by [`WalIterator`]
#[derive(Clone)]
pub struct WalRows {
    /// The rows read from the WAL File. All the rows with a given sequence number must be present
    /// in th same [`WalRows`].
    pub rows: Vec<RowEntry>,
    /// The id of the last WAL File for which all rows have been consumed by the iterator and
    /// returned wither in this [`WalRows`] or a [`WalRows`] returned by an earlier call to
    /// [`WalIterator::next`]
    pub last_consumed_wal_file_id: u64,
}

/// An iterator over rows in some range of the WAL
pub trait WalIterator: Send + 'static {
    /// Returns the next set of rows. Rows must be returned in sequence and WAL File order.
    /// Returns None when iterator's range is exhausted. Iterators created using an unbounded
    /// end range that have exhausted the current WAL block until new rows are appended and never
    /// return `None`.
    /// Returns [`WalError::WalTruncated`] if the iterator observes that the WAL was truncated
    /// while iterating.
    fn next(&mut self) -> impl Future<Output = Result<Option<WalRows>, WalError>> + Send;
}

/// API for reading from the WAL. Used by the Reader/
pub trait WalReader: Send + Sync + 'static {
    /// The iterator type returned by [`WalReader::iterator`].
    type Iterator: WalIterator;

    /// Returns an iterator over the specified range of WAL File IDs. The start of the range must
    /// not be `Unbounded`. If the end of the range is `Unbounded` then the returned iterator
    /// continues returning writes as new writes are appended to the WAL. Otherwise, it returns
    /// `None` upon reaching the end of the range.
    fn iterator(
        &self,
        wal_file_id_range: WalFileRange,
    ) -> impl Future<Output = Result<Self::Iterator, WalError>> + Send;

    /// Returns the ID of the last WAL file currently present after `replay_after_wal_id`, or
    /// `replay_after_wal_id` if no later WAL file is present. Implementations may use
    /// `replay_after_wal_id` as a known lower bound when locating the end of the WAL.
    fn last_wal_file_id(
        &self,
        replay_after_wal_id: u64,
    ) -> impl Future<Output = Result<u64, WalError>> + Send;
}

/// Trait that defines the contract between SlateDB's garbage collector and a custom WAL
/// implementation. SlateDB tracks the set of currently referenced WAL ranges in its manifest.
/// When the Garbage Collector runs, it computes this set and calls [`WalGc::collect`] so that
/// the implementation can clean up any un-referenced WAL storage.
pub trait WalGc: Send + Sync + 'static {
    /// Hook for garbage collecting the WAL. Takes a list of ranges of WAL Files that are currently
    /// referenced by some active Manifest. The implementation may delete any WAL File that is not
    /// included in the ranges in this list.
    fn collect(
        &self,
        referenced_ranges: Vec<WalFileRange>,
        min_age: Duration,
        dry_run: bool,
    ) -> impl Future<Output = Result<(), WalError>> + Send;
}

/// Administrative operations for a WAL implementation.
pub trait WalAdmin: Send + Sync + 'static {
    /// The garbage collector type returned by [`WalAdmin::garbage_collector`].
    type Gc: WalGc;

    /// Creates a garbage collector scoped to the WAL at `path`.
    ///
    /// ## Arguments
    /// - `path`: The database path whose WAL should be garbage collected.
    ///
    /// ## Returns
    /// A garbage collector that can remove unreferenced WAL files at `path`.
    fn garbage_collector(&self, path: &Path) -> Arc<Self::Gc>;

    /// Deletes the WAL at `path`.
    ///
    /// ## Arguments
    /// - `path`: The database path whose WAL should be deleted.
    /// - `dry_run`: If set to true, the implementation should just return the list of resources
    ///   that would be deleted without actually deleting anything.
    ///
    /// ## Returns
    /// `Ok(resources)` after the WAL has been deleted, or a [`WalError`] if deletion fails, where
    /// `resources` is a list of descriptions of resources that were deleted by this fn. This
    /// list is used to display the output of deleting the WAL (e.g. in logs or tool output)
    fn delete_wal(
        &self,
        path: &Path,
        dry_run: bool,
    ) -> impl Future<Output = Result<Vec<String>, WalError>> + Send;

    /// Given a path and WAL ID range, returns true if the WAL at that path is empty within the
    /// specified range. A WAL is empty if it holds no records.
    ///
    /// ## Arguments
    /// - `path`: The database path containing the WAL.
    /// - `replay_after_wal_id`: The exclusive lower bound of the WAL range to inspect.
    /// - `wal_id_last_seen`: The inclusive upper bound of the WAL range to inspect.
    ///
    /// ## Returns
    /// `Ok(true)` if the referenced WAL contains no records, `Ok(false)` if it contains records,
    /// or a [`WalError`] if the WAL could not be inspected.
    fn is_empty(
        &self,
        path: &Path,
        replay_after_wal_id: u64,
        wal_id_last_seen: u64,
    ) -> impl Future<Output = Result<bool, WalError>> + Send;

    /// Given a source path and manifest, copy the referenced WAL to a destination path and return
    /// a replay range. This call must be idempotent (TODO: clarify)
    ///
    /// ## Arguments
    /// - `from_path`: The db path that holds the source WAL range to be copied
    /// - `from_manifest`: The source manifest that identifies the WAL to copy
    /// - `to_path`: The db path of the clone that the WAL is being copied to.
    ///
    /// ## Returns
    /// A (u64, u64) pair. The first item will be used as the replay start point (exclusive). The
    /// second item should be the id of the last WAL file id in the copied WAL.
    fn clone_wal(
        &self,
        from_path: &Path,
        from_manifest: VersionedManifest,
        to_path: &Path,
    ) -> impl Future<Output = Result<(u64, u64), WalError>> + Send;
}

impl<R: WalReader> WalReader for Arc<R> {
    type Iterator = R::Iterator;

    async fn iterator(&self, wal_file_id_range: WalFileRange) -> Result<R::Iterator, WalError> {
        self.as_ref().iterator(wal_file_id_range).await
    }

    async fn last_wal_file_id(&self, replay_after_wal_id: u64) -> Result<u64, WalError> {
        self.as_ref().last_wal_file_id(replay_after_wal_id).await
    }
}

impl<G: WalGc> WalGc for Arc<G> {
    async fn collect(
        &self,
        referenced_ranges: Vec<WalFileRange>,
        min_age: Duration,
        dry_run: bool,
    ) -> Result<(), WalError> {
        self.as_ref()
            .collect(referenced_ranges, min_age, dry_run)
            .await
    }
}

impl<A: WalAdmin> WalAdmin for Arc<A> {
    type Gc = A::Gc;

    fn garbage_collector(&self, path: &Path) -> Arc<A::Gc> {
        self.as_ref().garbage_collector(path)
    }

    async fn delete_wal(&self, path: &Path, dry_run: bool) -> Result<Vec<String>, WalError> {
        self.as_ref().delete_wal(path, dry_run).await
    }

    async fn is_empty(
        &self,
        path: &Path,
        replay_after_wal_id: u64,
        wal_id_last_seen: u64,
    ) -> Result<bool, WalError> {
        self.as_ref()
            .is_empty(path, replay_after_wal_id, wal_id_last_seen)
            .await
    }

    async fn clone_wal(
        &self,
        from_path: &Path,
        from_manifest: VersionedManifest,
        to_path: &Path,
    ) -> Result<(u64, u64), WalError> {
        self.as_ref()
            .clone_wal(from_path, from_manifest, to_path)
            .await
    }
}

/// A placeholder WAL type for builders that use SlateDB's default WAL. It has no values.
///
/// Builders use it as the default type of a custom WAL component. Code never calls its methods.
#[derive(Debug)]
pub enum NoCustomWal {}

impl WriterInit for NoCustomWal {
    type Iterator = NoCustomWal;
    type Writer = NoCustomWal;

    async fn fence_and_init(
        &self,
        _manifest: &mut WriterManifest,
    ) -> Result<WriterInitResult<NoCustomWal, NoCustomWal>, WalError> {
        match *self {}
    }
}

impl WalWriter for NoCustomWal {
    async fn append(&mut self, _write_batch: &[RowEntry]) -> Result<(), WalError> {
        match *self {}
    }

    async fn flush(&mut self) -> Result<WalFlushResult, WalError> {
        match *self {}
    }

    fn observer(&self) -> Box<dyn WalObserver> {
        match *self {}
    }

    fn status(&self) -> Result<WalStatus, WalStatus> {
        match *self {}
    }

    async fn close(&mut self) -> Result<(), WalError> {
        match *self {}
    }
}

impl WalIterator for NoCustomWal {
    async fn next(&mut self) -> Result<Option<WalRows>, WalError> {
        match *self {}
    }
}

impl WalReader for NoCustomWal {
    type Iterator = NoCustomWal;

    async fn iterator(&self, _wal_file_id_range: WalFileRange) -> Result<NoCustomWal, WalError> {
        match *self {}
    }

    async fn last_wal_file_id(&self, _replay_after_wal_id: u64) -> Result<u64, WalError> {
        match *self {}
    }
}

impl WalGc for NoCustomWal {
    async fn collect(
        &self,
        _referenced_ranges: Vec<WalFileRange>,
        _min_age: Duration,
        _dry_run: bool,
    ) -> Result<(), WalError> {
        match *self {}
    }
}

impl WalAdmin for NoCustomWal {
    type Gc = NoCustomWal;

    fn garbage_collector(&self, _path: &Path) -> Arc<NoCustomWal> {
        match *self {}
    }

    async fn delete_wal(&self, _path: &Path, _dry_run: bool) -> Result<Vec<String>, WalError> {
        match *self {}
    }

    async fn is_empty(
        &self,
        _path: &Path,
        _replay_after_wal_id: u64,
        _wal_id_last_seen: u64,
    ) -> Result<bool, WalError> {
        match *self {}
    }

    async fn clone_wal(
        &self,
        _from_path: &Path,
        _from_manifest: VersionedManifest,
        _to_path: &Path,
    ) -> Result<(u64, u64), WalError> {
        match *self {}
    }
}

/// A WAL component that is either SlateDB's default implementation or a custom one. Each call
/// matches on the variant, so both sides use static dispatch.
#[derive(Clone)]
pub(crate) enum EitherWal<D, C> {
    Default(D),
    Custom(C),
}

impl<D: WriterInit, C: WriterInit> WriterInit for EitherWal<D, C> {
    type Iterator = EitherWal<D::Iterator, C::Iterator>;
    type Writer = EitherWal<D::Writer, C::Writer>;

    async fn fence_and_init(
        &self,
        manifest: &mut WriterManifest,
    ) -> Result<WriterInitResult<Self::Iterator, Self::Writer>, WalError> {
        match self {
            Self::Default(init) => {
                let result = init.fence_and_init(manifest).await?;
                Ok(WriterInitResult {
                    replay_iterator: EitherWal::Default(result.replay_iterator),
                    wal_writer: EitherWal::Default(result.wal_writer),
                })
            }
            Self::Custom(init) => {
                let result = init.fence_and_init(manifest).await?;
                Ok(WriterInitResult {
                    replay_iterator: EitherWal::Custom(result.replay_iterator),
                    wal_writer: EitherWal::Custom(result.wal_writer),
                })
            }
        }
    }
}

impl<D: WalAdmin, C: WalAdmin> WalAdmin for EitherWal<D, C> {
    type Gc = EitherWal<Arc<D::Gc>, Arc<C::Gc>>;

    fn garbage_collector(&self, path: &Path) -> Arc<Self::Gc> {
        Arc::new(match self {
            Self::Default(a) => EitherWal::Default(a.garbage_collector(path)),
            Self::Custom(a) => EitherWal::Custom(a.garbage_collector(path)),
        })
    }

    async fn delete_wal(&self, path: &Path, dry_run: bool) -> Result<Vec<String>, WalError> {
        match self {
            Self::Default(a) => a.delete_wal(path, dry_run).await,
            Self::Custom(a) => a.delete_wal(path, dry_run).await,
        }
    }

    async fn is_empty(
        &self,
        path: &Path,
        replay_after_wal_id: u64,
        wal_id_last_seen: u64,
    ) -> Result<bool, WalError> {
        match self {
            Self::Default(a) => {
                a.is_empty(path, replay_after_wal_id, wal_id_last_seen)
                    .await
            }
            Self::Custom(a) => {
                a.is_empty(path, replay_after_wal_id, wal_id_last_seen)
                    .await
            }
        }
    }

    async fn clone_wal(
        &self,
        from_path: &Path,
        from_manifest: VersionedManifest,
        to_path: &Path,
    ) -> Result<(u64, u64), WalError> {
        match self {
            Self::Default(a) => a.clone_wal(from_path, from_manifest, to_path).await,
            Self::Custom(a) => a.clone_wal(from_path, from_manifest, to_path).await,
        }
    }
}

impl<D: WalWriter, C: WalWriter> WalWriter for EitherWal<D, C> {
    async fn append(&mut self, write_batch: &[RowEntry]) -> Result<(), WalError> {
        match self {
            Self::Default(w) => w.append(write_batch).await,
            Self::Custom(w) => w.append(write_batch).await,
        }
    }

    async fn flush(&mut self) -> Result<WalFlushResult, WalError> {
        match self {
            Self::Default(w) => w.flush().await,
            Self::Custom(w) => w.flush().await,
        }
    }

    async fn request_flush(&mut self) -> Result<FlushResultFuture, WalError> {
        match self {
            Self::Default(w) => w.request_flush().await,
            Self::Custom(w) => w.request_flush().await,
        }
    }

    fn should_flush_memtable(&self, replay_after_wal_id: u64) -> bool {
        match self {
            Self::Default(w) => w.should_flush_memtable(replay_after_wal_id),
            Self::Custom(w) => w.should_flush_memtable(replay_after_wal_id),
        }
    }

    fn observer(&self) -> Box<dyn WalObserver> {
        match self {
            Self::Default(w) => w.observer(),
            Self::Custom(w) => w.observer(),
        }
    }

    fn status(&self) -> Result<WalStatus, WalStatus> {
        match self {
            Self::Default(w) => w.status(),
            Self::Custom(w) => w.status(),
        }
    }

    async fn close(&mut self) -> Result<(), WalError> {
        match self {
            Self::Default(w) => w.close().await,
            Self::Custom(w) => w.close().await,
        }
    }
}

impl<D: WalIterator, C: WalIterator> WalIterator for EitherWal<D, C> {
    async fn next(&mut self) -> Result<Option<WalRows>, WalError> {
        match self {
            Self::Default(i) => i.next().await,
            Self::Custom(i) => i.next().await,
        }
    }
}

impl<D: WalReader, C: WalReader> WalReader for EitherWal<D, C> {
    type Iterator = EitherWal<D::Iterator, C::Iterator>;

    async fn iterator(&self, wal_file_id_range: WalFileRange) -> Result<Self::Iterator, WalError> {
        match self {
            Self::Default(r) => Ok(EitherWal::Default(r.iterator(wal_file_id_range).await?)),
            Self::Custom(r) => Ok(EitherWal::Custom(r.iterator(wal_file_id_range).await?)),
        }
    }

    async fn last_wal_file_id(&self, replay_after_wal_id: u64) -> Result<u64, WalError> {
        match self {
            Self::Default(r) => r.last_wal_file_id(replay_after_wal_id).await,
            Self::Custom(r) => r.last_wal_file_id(replay_after_wal_id).await,
        }
    }
}

impl<D: WalGc, C: WalGc> WalGc for EitherWal<D, C> {
    async fn collect(
        &self,
        referenced_ranges: Vec<WalFileRange>,
        min_age: Duration,
        dry_run: bool,
    ) -> Result<(), WalError> {
        match self {
            Self::Default(g) => g.collect(referenced_ranges, min_age, dry_run).await,
            Self::Custom(g) => g.collect(referenced_ranges, min_age, dry_run).await,
        }
    }
}

impl From<WalStatus> for WalError {
    fn from(status: WalStatus) -> Self {
        status
            .closed_reason
            .expect("unexpected conversion of wal status with no error")
    }
}

impl From<WalStatus> for SlateDBError {
    fn from(status: WalStatus) -> Self {
        WalError::from(status).into()
    }
}

impl From<SlateDBError> for WalError {
    fn from(value: SlateDBError) -> Self {
        let public: crate::Error = value.clone().into();
        match public.kind() {
            ErrorKind::Closed(CloseReason::Fenced) => WalError::Fenced,
            ErrorKind::Closed(CloseReason::Clean) => WalError::Closed,
            ErrorKind::Closed(_) => WalError::InternalError(Arc::new(value)),
            ErrorKind::Unavailable => WalError::Unavailable(Arc::new(value)),
            ErrorKind::Invalid => WalError::InternalError(Arc::new(value)),
            ErrorKind::Data => WalError::DataError(Arc::new(value)),
            ErrorKind::Internal => WalError::InternalError(Arc::new(value)),
            ErrorKind::Transaction => WalError::InternalError(Arc::new(value)),
        }
    }
}

impl From<WalError> for SlateDBError {
    fn from(value: WalError) -> Self {
        match value {
            WalError::Fenced => SlateDBError::Fenced,
            WalError::WalTruncated(wal_id) => SlateDBError::WalTruncated(wal_id),
            WalError::Closed => SlateDBError::Closed,
            WalError::Unavailable(err) => SlateDBError::WalUnavailable(err),
            WalError::DataError(err) => SlateDBError::WalDataError(err),
            WalError::InternalError(err) => SlateDBError::WalInternalError(err),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::WalError;
    use std::sync::Arc;

    #[test]
    fn wal_error_display() {
        let source = || {
            Arc::new(std::io::Error::other("source error"))
                as Arc<dyn std::error::Error + Send + Sync + 'static>
        };

        assert_eq!(WalError::Fenced.to_string(), "WAL writer was fenced");
        assert_eq!(
            WalError::WalTruncated(123).to_string(),
            "WAL was truncated at file 123"
        );
        assert_eq!(WalError::Closed.to_string(), "WAL is closed");
        assert_eq!(
            WalError::Unavailable(source()).to_string(),
            "WAL is unavailable: source error"
        );
        assert_eq!(
            WalError::DataError(source()).to_string(),
            "WAL data error: source error"
        );
        assert_eq!(
            WalError::InternalError(source()).to_string(),
            "WAL internal error: source error"
        );
    }
}
