use crate::error::Error;
use slatedb::db_cache::{
    foyer, moka, CacheFetch, CacheLoadFuture, CachedEntry, CachedKey, DbCache as CoreDbCache,
    DefaultDbCache, SplitCache,
};
use std::sync::Arc;
use std::time::Duration;

/// Options for configuring Foyer DB cache.
#[derive(Clone, Debug, uniffi::Record)]
pub struct FoyerCacheOptions {
    pub max_capacity: u64,
    pub shards: u64,
}

impl From<FoyerCacheOptions> for foyer::FoyerCacheOptions {
    fn from(value: FoyerCacheOptions) -> Self {
        foyer::FoyerCacheOptions {
            max_capacity: value.max_capacity,
            shards: value.shards as usize,
        }
    }
}

/// Options for configuring Moka DB cache.
#[derive(Clone, Debug, uniffi::Record)]
pub struct MokaCacheOptions {
    pub max_capacity: u64,
    pub time_to_live: Option<u64>,
    pub time_to_idle: Option<u64>,
}

impl From<MokaCacheOptions> for moka::MokaCacheOptions {
    fn from(value: MokaCacheOptions) -> Self {
        moka::MokaCacheOptions {
            max_capacity: value.max_capacity,
            time_to_live: value.time_to_live.map(Duration::from_millis),
            time_to_idle: value.time_to_idle.map(Duration::from_millis),
        }
    }
}

/// Database cache used to store blocks in memory.
#[derive(uniffi::Object)]
pub struct DbCache {
    pub(crate) inner: Arc<CacheImpl>,
}

/// A cache that a bindings user creates directly.
pub(crate) enum LeafCache {
    Foyer(foyer::FoyerCache),
    Moka(moka::MokaCache),
}

/// The cache kinds that the bindings can use. The builders use one type for all of them.
///
/// A split cache holds only leaf caches. A recursive enum would give an infinite future type.
pub(crate) enum CacheImpl {
    /// The default cache of a builder.
    Default(Arc<DefaultDbCache>),
    Leaf(Arc<LeafCache>),
    Split(SplitCache<LeafCache, LeafCache>),
}

/// Implements the core `DbCache` trait for `$ty`. Each method calls the cache inside the
/// variant.
macro_rules! dispatch_db_cache {
    ($ty:ident { $($variant:ident),+ }) => {
        impl CoreDbCache for $ty {
            async fn get_block(
                &self,
                key: &CachedKey,
            ) -> Result<Option<CachedEntry>, slatedb::Error> {
                match self { $($ty::$variant(c) => c.get_block(key).await),+ }
            }

            async fn get_index(
                &self,
                key: &CachedKey,
            ) -> Result<Option<CachedEntry>, slatedb::Error> {
                match self { $($ty::$variant(c) => c.get_index(key).await),+ }
            }

            async fn get_filter(
                &self,
                key: &CachedKey,
            ) -> Result<Option<CachedEntry>, slatedb::Error> {
                match self { $($ty::$variant(c) => c.get_filter(key).await),+ }
            }

            async fn get_stats(
                &self,
                key: &CachedKey,
            ) -> Result<Option<CachedEntry>, slatedb::Error> {
                match self { $($ty::$variant(c) => c.get_stats(key).await),+ }
            }

            async fn insert(&self, key: CachedKey, value: CachedEntry) {
                match self { $($ty::$variant(c) => c.insert(key, value).await),+ }
            }

            async fn remove(&self, key: &CachedKey) {
                match self { $($ty::$variant(c) => c.remove(key).await),+ }
            }

            fn entry_count(&self) -> u64 {
                match self { $($ty::$variant(c) => c.entry_count()),+ }
            }

            async fn close(&self) -> Result<(), slatedb::Error> {
                match self { $($ty::$variant(c) => c.close().await),+ }
            }

            async fn flush_scope(&self, db_cache_id: u64) -> Result<(), slatedb::Error> {
                match self { $($ty::$variant(c) => c.flush_scope(db_cache_id).await),+ }
            }

            async fn flush_to_disk(&self) -> Result<(), slatedb::Error> {
                match self { $($ty::$variant(c) => c.flush_to_disk().await),+ }
            }

            async fn fetch_block<L, Fut>(
                &self,
                key: CachedKey,
                loader: L,
            ) -> Result<CacheFetch, slatedb::Error>
            where
                L: FnOnce() -> Fut + Send,
                Fut: CacheLoadFuture,
            {
                match self { $($ty::$variant(c) => c.fetch_block(key, loader).await),+ }
            }

            async fn fetch_index<L, Fut>(
                &self,
                key: CachedKey,
                loader: L,
            ) -> Result<CacheFetch, slatedb::Error>
            where
                L: FnOnce() -> Fut + Send,
                Fut: CacheLoadFuture,
            {
                match self { $($ty::$variant(c) => c.fetch_index(key, loader).await),+ }
            }

            async fn fetch_filter<L, Fut>(
                &self,
                key: CachedKey,
                loader: L,
            ) -> Result<CacheFetch, slatedb::Error>
            where
                L: FnOnce() -> Fut + Send,
                Fut: CacheLoadFuture,
            {
                match self { $($ty::$variant(c) => c.fetch_filter(key, loader).await),+ }
            }

            async fn fetch_stats<L, Fut>(
                &self,
                key: CachedKey,
                loader: L,
            ) -> Result<CacheFetch, slatedb::Error>
            where
                L: FnOnce() -> Fut + Send,
                Fut: CacheLoadFuture,
            {
                match self { $($ty::$variant(c) => c.fetch_stats(key, loader).await),+ }
            }
        }
    };
}

dispatch_db_cache!(LeafCache { Foyer, Moka });
dispatch_db_cache!(CacheImpl {
    Default,
    Leaf,
    Split
});

impl DbCache {
    fn leaf(&self, role: &str) -> Result<Arc<LeafCache>, Error> {
        match self.inner.as_ref() {
            CacheImpl::Leaf(leaf) => Ok(leaf.clone()),
            CacheImpl::Default(_) | CacheImpl::Split(_) => Err(Error::Invalid {
                message: format!("the {role} cache of a split cache must be a Foyer or Moka cache"),
            }),
        }
    }
}

#[uniffi::export]
impl DbCache {
    /// Creates a new Foyer based DB cache.
    #[uniffi::constructor]
    pub fn new_foyer_cache(options: FoyerCacheOptions) -> Result<Arc<Self>, Error> {
        Ok(Arc::new(Self {
            inner: Arc::new(CacheImpl::Leaf(Arc::new(LeafCache::Foyer(
                foyer::FoyerCache::new_with_opts(options.into()),
            )))),
        }))
    }

    /// Creates a new Moka based DB cache.
    #[uniffi::constructor]
    pub fn new_moka_cache(options: MokaCacheOptions) -> Result<Arc<Self>, Error> {
        Ok(Arc::new(Self {
            inner: Arc::new(CacheImpl::Leaf(Arc::new(LeafCache::Moka(
                moka::MokaCache::new_with_opts(options.into()),
            )))),
        }))
    }

    /// Creates a new split cache with separate block and metadata capacities.
    ///
    /// Both caches must be Foyer or Moka caches. A split cache cannot hold another split cache.
    #[uniffi::constructor]
    pub fn new_split_cache(
        block_cache: Arc<Self>,
        meta_cache: Arc<Self>,
    ) -> Result<Arc<Self>, Error> {
        let inner = Arc::new(CacheImpl::Split(
            SplitCache::new()
                .with_block_cache(Some(block_cache.leaf("block")?))
                .with_meta_cache(Some(meta_cache.leaf("meta")?)),
        ));
        Ok(Arc::new(Self { inner }))
    }
}
