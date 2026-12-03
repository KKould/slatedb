# Static dispatch: user-facing API changes

SlateDB extension traits no longer use `async_trait` or `Arc<dyn Trait>`. The `object_store`
traits keep `async_trait`.

## Implement a trait

Write `async fn` in the impl. Do not add `#[async_trait]`.

```rust
impl BlockTransformer for Xor {
    async fn encode(&self, data: Bytes) -> Result<Bytes, Error> { /* ... */ }
    async fn decode(&self, data: Bytes) -> Result<Bytes, Error> { /* ... */ }
}
```

## Builders change type

A setter that takes an implementation returns a new builder type. Use one chain.

```rust
// Does not compile now.
let mut builder = Db::builder(path, store);
builder = builder.with_db_cache(cache, 0);

// Use this.
let builder = Db::builder(path, store).with_db_cache(cache, 0);
```

## Db type

With the defaults, `Db` does not change. With a custom cache or transformer, name them:

```rust
type MyDb = Db<FoyerCache>;          // custom cache
type MyDb2 = Db<FoyerCache, Xor>;    // custom cache and transformer
```

The same applies to `DbReader`, `DbSnapshot`, `DbTransaction`, `DbIterator`, and
`DbRecencyIterator`. A function that accepts any `Db` must be generic:

```rust
async fn read<C: DbCache, B: BlockTransformer>(db: &Db<C, B>) { /* ... */ }
```

## Choose at runtime

To pick a cache at runtime, define an enum with `db_cache_enum!`. The macro implements
`DbCache` and forwards each method to the variant.

```rust
slatedb::db_cache_enum! {
    pub enum MyCache {
        Foyer(FoyerCache),
        Moka(MokaCache),
    }
}
```

## DbCache methods

- `get_block`, `get_index`, `get_filter`, and `get_stats` are now one method:
  `get(kind, key)`. `kind` is a `CacheKind`: `Block`, `Index`, `Filter`, or `Stats`.
- The four `fetch_*` methods are now one method: `fetch(kind, key, loader)`.
- `CacheLoader` is removed. A loader is a closure: `|| async move { Ok(entry) }`.
- `DefaultDbCache` is now a type alias of a `SplitCache`.
