use super::codec::UnresolvedBlocks;
use super::{LevelStorage, StorageResult};
use crate::chunk::Chunk;
use crate::test_util::Lcg;
use bevy_leveldb::leveldb::engine::FileId;
use bevy_leveldb::{Bytes, Error, ErrorKind, Files, LevelDb, MemFiles, Options, WriteBatch};
use chorus_block::BlockId;
use chorus_block::block_registry::BlockRegistry;
use chorus_vanilla_data::DEFINITIONS;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

pub(super) struct TempWorld(pub(super) PathBuf);

impl LevelStorage {
    pub(super) fn put(&self, key: Vec<u8>, value: Vec<u8>) {
        let mut batch = WriteBatch::new();
        batch.put(&key, &value);
        self.write(batch).unwrap();
    }

    pub(super) fn delete(&self, key: Vec<u8>) {
        let mut batch = WriteBatch::new();
        batch.delete(&key);
        self.write(batch).unwrap();
    }

    pub(super) fn get(&mut self, key: &[u8]) -> StorageResult<Option<Vec<u8>>> {
        self.driver.get(key.to_vec())
    }

    pub(super) fn create_files(files: &FullDisk) {
        let mut db = LevelDb::open_with(files.clone(), Options::default().create_if_missing(true)).unwrap();
        let opened = db.wait_idle();
        db.wait(opened).unwrap();
    }

    pub(super) fn reported(&mut self) -> UnresolvedBlocks {
        self.driver.collect();
        std::mem::take(&mut self.driver.unresolved)
    }
}

/// Files in memory on a disk that can be set full, which fails every write and leaves reads alone.
#[derive(Clone, Default)]
pub(super) struct FullDisk {
    files: MemFiles,
    full: Arc<AtomicBool>,
}

impl FullDisk {
    pub(super) fn set_full(&self, full: bool) {
        self.full.store(full, Ordering::Relaxed);
    }

    fn space(&self) -> bevy_leveldb::Result<()> {
        match self.full.load(Ordering::Relaxed) {
            true => Err(Error::new(ErrorKind::Io, "no space left")),
            false => Ok(()),
        }
    }
}

impl Files for FullDisk {
    type Handle = <MemFiles as Files>::Handle;
    type Lock = <MemFiles as Files>::Lock;

    fn lock(&self) -> bevy_leveldb::Result<Self::Lock> {
        self.files.lock()
    }

    fn list(&self) -> bevy_leveldb::Result<Vec<FileId>> {
        self.files.list()
    }

    fn open(&self, file: FileId) -> bevy_leveldb::Result<Self::Handle> {
        self.files.open(file)
    }

    fn create(&self, file: FileId) -> bevy_leveldb::Result<Self::Handle> {
        self.space()?;
        self.files.create(file)
    }

    fn open_append(&self, file: FileId) -> bevy_leveldb::Result<Self::Handle> {
        self.files.open_append(file)
    }

    fn read_all(&self, file: FileId) -> bevy_leveldb::Result<Bytes> {
        self.files.read_all(file)
    }

    fn read(&self, handle: &Self::Handle, offset: u64, len: usize) -> bevy_leveldb::Result<Bytes> {
        self.files.read(handle, offset, len)
    }

    fn append(&self, handle: &Self::Handle, data: Vec<u8>) -> bevy_leveldb::Result<Option<Vec<u8>>> {
        self.space()?;
        self.files.append(handle, data)
    }

    fn sync(&self, handle: &Self::Handle) -> bevy_leveldb::Result<()> {
        self.files.sync(handle)
    }

    fn rename(&self, from: FileId, to: FileId) -> bevy_leveldb::Result<()> {
        self.files.rename(from, to)
    }

    fn remove(&self, file: FileId) -> bevy_leveldb::Result<()> {
        self.files.remove(file)
    }

    fn archive(&self, file: FileId) -> bevy_leveldb::Result<()> {
        self.files.archive(file)
    }

    fn sync_dir(&self) -> bevy_leveldb::Result<()> {
        self.files.sync_dir()
    }
}

impl TempWorld {
    pub(super) fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("chorus-level-test-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        Self(path)
    }
}

impl Drop for TempWorld {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

pub(super) fn damage_table(world: &TempWorld) {
    let mut files = std::fs::read_dir(world.0.join("db")).unwrap().map(|entry| entry.unwrap().path());
    let table = files.find(|path| path.extension().is_some_and(|extension| extension == "ldb")).unwrap();
    let mut bytes = std::fs::read(&table).unwrap();
    bytes[100..164].iter_mut().for_each(|byte| *byte ^= 0xff);
    std::fs::write(&table, bytes).unwrap();
}

pub(super) fn registry() -> BlockRegistry {
    let mut registry = BlockRegistry::new();
    registry.register_all(DEFINITIONS.iter().copied());
    registry
}

pub(super) fn pool(registry: &BlockRegistry, size: usize) -> Vec<i32> {
    let mut ids: Vec<i32> = registry.get_all_block_ids().into_iter().map(BlockId::raw).collect();
    ids.sort_unstable();
    ids.truncate(size);
    ids
}

pub(super) fn filled_chunk(rng: &mut Lcg, air: i32, blocks: &[i32], biomes: &[i32], x: i32, z: i32) -> Chunk {
    let mut chunk = Chunk::new(x, z, -4, 24, air, 1);
    for _ in 0..3000 {
        let (bx, bz) = (rng.below(16) as u8, rng.below(16) as u8);
        let y = rng.below(384) as i32 - 64;
        let block = blocks[rng.below(blocks.len() as u32) as usize];
        chunk.set_block(bx, y, bz, (rng.below(8) == 0) as usize, block);
    }
    for _ in 0..1500 {
        let y = rng.below(384) as i32 - 64;
        chunk.set_biome(rng.below(16) as u8, y, rng.below(16) as u8, biomes[rng.below(biomes.len() as u32) as usize]);
    }
    chunk
}

pub(super) fn assert_same(loaded: &Chunk, original: &Chunk) {
    assert_eq!((loaded.x, loaded.z), (original.x, original.z));
    assert_eq!(loaded.sub_chunk_count(), original.sub_chunk_count());
    for y in -64..320 {
        for x in 0..16u8 {
            for z in 0..16u8 {
                for layer in 0..2 {
                    assert_eq!(loaded.get_block(x, y, z, layer), original.get_block(x, y, z, layer), "block {x} {y} {z} layer {layer}");
                }
                assert_eq!(loaded.get_biome(x, y, z), original.get_biome(x, y, z), "biome {x} {y} {z}");
            }
        }
    }
}

pub(super) fn settle(storage: &mut LevelStorage) {
    while storage.has_work() {
        storage.drive_requests(Instant::now() + Duration::from_millis(5));
        storage.drive_jobs(Instant::now() + Duration::from_millis(5));
    }
}
