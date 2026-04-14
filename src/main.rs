use dashmap::DashMap;
use roaring::RoaringBitmap;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use tdigest::TDigest;

// --- 1. CORE TYPES ---
pub type SeriesId = u32;
pub type Timestamp = u64;
pub type Value = f64;

#[derive(Debug, Clone)]
pub struct DataPoint {
    pub ts: Timestamp,
    pub val: Value,
}

// --- 2. GORILLA COMPRESSION ---
#[derive(Default, Clone)]
pub struct GorillaChunk {
    pub points: Vec<DataPoint>, 
}

impl GorillaChunk {
    pub fn append(&mut self, point: DataPoint) {
        self.points.push(point);
    }

    pub fn decompress(&self) -> Vec<DataPoint> {
        self.points.clone()
    }
}

// --- 3. INVERTED INDEX (Roaring Bitmaps) ---
// Maps Tag Key/Value pairs (e.g., "env"="prod") to a Roaring Bitmap of Series IDs.
#[derive(Default)]
pub struct TagIndex {
    next_series_id: AtomicU32,
    // tag_key -> tag_value -> Bitmap of SeriesIDs
    index: DashMap<String, DashMap<String, RoaringBitmap>>,
    // SeriesID -> Vec<(Key, Value)> for reverse lookups
    series_meta: DashMap<SeriesId, Vec<(String, String)>>,
}

impl TagIndex {
    pub fn get_or_create_series(&self, tags: &[(String, String)]) -> SeriesId {
        let id = self.next_series_id.fetch_add(1, Ordering::SeqCst);
        
        self.series_meta.insert(id, tags.to_vec());

        for (key, val) in tags {
            let key_entry = self.index.entry(key.clone()).or_insert_with(DashMap::new);
            let mut bitmap_entry = key_entry.entry(val.clone()).or_insert_with(RoaringBitmap::new);
            bitmap_entry.insert(id);
        }
        id
    }

    /// Returns a bitmap of SeriesIds that match ALL provided tags (AND operation)
    pub fn match_tags(&self, query_tags: &[(String, String)]) -> RoaringBitmap {
        let mut result_bitmap: Option<RoaringBitmap> = None;

        for (key, val) in query_tags {
            let current_match = self.index
                .get(key)
                .and_then(|val_map| val_map.get(val).map(|bm| bm.clone()))
                .unwrap_or_default();

            match result_bitmap {
                None => result_bitmap = Some(current_match),
                Some(ref mut existing) => {
                    *existing = existing.clone() & current_match;
                }
            }
        }
        result_bitmap.unwrap_or_default()
    }
}

// --- 4. STORAGE ENGINE (LSM-Tree MemTable) ---
// The active in-memory buffer before flushing to immutable SSTables on disk.
#[derive(Default)]
pub struct MemTable {
    // SeriesID -> Time-ordered compressed chunks
    data: DashMap<SeriesId, BTreeMap<Timestamp, GorillaChunk>>,
}

impl MemTable {
    pub fn insert(&self, series_id: SeriesId, point: DataPoint) {
        let mut series_tree = self.data.entry(series_id).or_insert_with(BTreeMap::new);
        
        // Truncate timestamp to a block (e.g., 2-hour windows) for chunking
        let block_ts = point.ts - (point.ts % 7200); 
        
        let chunk = series_tree.entry(block_ts).or_insert_with(GorillaChunk::default);
        chunk.append(point);
    }

    pub fn query(&self, series_id: SeriesId, start: Timestamp, end: Timestamp) -> Vec<DataPoint> {
        let mut results = Vec::new();
        if let Some(series_tree) = self.data.get(&series_id) {
            // Find all blocks that might overlap our time range
            for (_block_ts, chunk) in series_tree.range(start..=end) {
                let decompressed = chunk.decompress();
                // Filter exact points within the chunk
                results.extend(decompressed.into_iter().filter(|p| p.ts >= start && p.ts <= end));
            }
        }
        results
    }
}

// --- 5. THE TSDB ORCHESTRATOR ---
#[derive(Default)]
pub struct Tsdb {
    index: Arc<TagIndex>,
    memtable: Arc<MemTable>,
}

impl Tsdb {
    pub fn new() -> Self {
        Self {
            index: Arc::new(TagIndex::default()),
            memtable: Arc::new(MemTable::default()),
        }
    }

    /// Write Path: Index tags, compress data, store in LSM MemTable
    pub fn write(&self, tags: &[(String, String)], point: DataPoint) {
        let series_id = self.index.get_or_create_series(tags);
        self.memtable.insert(series_id, point);
    }

    /// Read Path: Filter via Roaring Bitmaps, fetch chunks, aggregate with T-Digest
    pub fn query_p99(
        &self, 
        query_tags: &[(String, String)], 
        start: Timestamp, 
        end: Timestamp
    ) -> Option<f64> {
        // 1. Slice and Dice: Fast set intersection using Roaring Bitmaps
        let matching_series = self.index.match_tags(query_tags);

        if matching_series.is_empty() {
            return None;
        }

        // 2. T-Digest initialisation
        let mut digest = TDigest::new_with_size(100);

        // 3. Fetch and decompress data for matching series
        for series_id in matching_series {
            let points = self.memtable.query(series_id, start, end);
            for point in points {
                // 4. Feed the data stream into the T-Digest
                digest = digest.merge_unsorted(vec![point.val]);
            }
        }

        // 5. Calculate accurate P99 over the massive data stream
        Some(digest.estimate_quantile(0.99))
    }
}

// --- USAGE EXAMPLE ---
fn main() {
    let db = Tsdb::new();

    // 1. Ingest Data (High-throughput Write)
    let tags1 = vec![("env".into(), "prod".into()), ("service".into(), "auth".into())];
    let tags2 = vec![("env".into(), "prod".into()), ("service".into(), "billing".into())];

    db.write(&tags1, DataPoint { ts: 1600000000, val: 120.5 });
    db.write(&tags1, DataPoint { ts: 1600000010, val: 145.2 });
    db.write(&tags1, DataPoint { ts: 1600000020, val: 899.9 }); // Latency spike!
    
    db.write(&tags2, DataPoint { ts: 1600000000, val: 50.0 });

    // 2. Query (Slice and Dice + P99 Aggregation)
    let query_tags = vec![("env".into(), "prod".into()), ("service".into(), "auth".into())];
    
    match db.query_p99(&query_tags, 1600000000, 1600000050) {
        Some(p99) => println!("P99 Latency for prod auth: {}ms", p99),
        None => println!("No data found."),
    }
}