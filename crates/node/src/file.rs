use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::marker::PhantomData;
use std::path::{Path, PathBuf};

use consensus::Commit;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::core::Block;
use crate::storage::Storage;

const HEADER: usize = 8;

fn checksum(bytes: &[u8]) -> [u8; 4] {
    let hash = blake3::hash(bytes);
    let mut sum = [0; 4];
    sum.copy_from_slice(&hash.as_bytes()[..4]);
    sum
}

fn records(bytes: &[u8]) -> (Vec<&[u8]>, usize) {
    let mut records = Vec::new();
    let mut at = 0;
    while let Some(header) = bytes.get(at..at + HEADER) {
        let len = u32::from_le_bytes(header[..4].try_into().expect("four bytes")) as usize;
        let Some(body) = bytes.get(at + HEADER..at + HEADER + len) else {
            break;
        };
        if checksum(body) != header[4..] {
            break;
        }
        records.push(body);
        at += HEADER + len;
    }
    (records, at)
}

pub struct FileStorage<P> {
    dir: PathBuf,
    log: File,
    payload: PhantomData<fn() -> P>,
}

impl<P> FileStorage<P> {
    pub fn open(dir: impl AsRef<Path>) -> io::Result<Self> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;
        let path = dir.join("blocks.log");
        let mut log = OpenOptions::new()
            .read(true)
            .append(true)
            .create(true)
            .open(&path)?;
        let mut bytes = Vec::new();
        log.read_to_end(&mut bytes)?;
        let (_, complete) = records(&bytes);
        if complete < bytes.len() {
            log.set_len(complete as u64)?;
            log.sync_all()?;
        }
        Ok(Self {
            dir,
            log,
            payload: PhantomData,
        })
    }
}

impl<P: Serialize + DeserializeOwned> Storage<P> for FileStorage<P> {
    fn blocks(&self) -> Vec<(Block<P>, Commit)> {
        let bytes = fs::read(self.dir.join("blocks.log")).expect("the block log is readable");
        records(&bytes)
            .0
            .into_iter()
            .map(|record| rmp_serde::from_slice(record).expect("a stored block decodes"))
            .collect()
    }

    fn append(&mut self, block: &Block<P>, commit: &Commit) {
        let body = rmp_serde::to_vec(&(block, commit)).expect("a block encodes");
        let mut record = Vec::with_capacity(HEADER + body.len());
        record.extend_from_slice(&(body.len() as u32).to_le_bytes());
        record.extend_from_slice(&checksum(&body));
        record.extend_from_slice(&body);
        self.log
            .write_all(&record)
            .and_then(|()| self.log.sync_data())
            .expect("the block log is writable");
    }

    fn snapshot(&self) -> Option<Vec<u8>> {
        fs::read(self.dir.join("snapshot")).ok()
    }

    fn save_snapshot(&mut self, bytes: &[u8]) {
        let temporary = self.dir.join("snapshot.tmp");
        File::create(&temporary)
            .and_then(|mut file| {
                file.write_all(bytes)?;
                file.sync_all()
            })
            .and_then(|()| fs::rename(&temporary, self.dir.join("snapshot")))
            .expect("the snapshot is writable");
    }
}
