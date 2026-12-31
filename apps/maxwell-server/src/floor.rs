//! One managed Planck stream per private local directory.
use crate::error::{ServerError, ServerResult};
use maxwell_core::{FeedId, SessionId};
use maxwell_planck::{
    VenueStart,
    planck_wire::{Following, VenueId, Verdict},
};
use std::{
    fs::{self, File},
    io::{Read, Write},
    path::PathBuf,
};

/// Creation is explicit. Resume never enrolls a different history on failure.
#[derive(Debug, Clone)]
pub enum FloorMode {
    Create(PathBuf),
    Resume(PathBuf),
}

pub(crate) fn next_session(id: SessionId) -> ServerResult<SessionId> {
    id.raw()
        .checked_add(1)
        .map(SessionId::new)
        .ok_or(ServerError::RecoveryUnavailable)
}

#[derive(Default)]
pub(crate) struct Floor {
    pub(crate) live: Following,
    store: Option<Store>,
}

impl Floor {
    pub(crate) fn volatile(allow_unmanaged: bool) -> Self {
        Self {
            live: Following {
                allow_unmanaged,
                ..Following::default()
            },
            store: None,
        }
    }

    pub(crate) fn open(mode: &FloorMode, feed: &mut FeedId) -> ServerResult<Self> {
        let path = match mode {
            FloorMode::Create(p) => {
                let mut builder = fs::DirBuilder::new();
                #[cfg(unix)]
                {
                    use std::os::unix::fs::DirBuilderExt;
                    builder.mode(0o700);
                }
                builder.create(p)?;
                p
            }
            FloorMode::Resume(p) => p,
        };
        if !path.symlink_metadata()?.is_dir() {
            return Err(invalid());
        }
        let root = path.canonicalize()?;
        let dir = File::open(&root)?;
        dir.try_lock().map_err(std::io::Error::from)?;
        if root.join("next").try_exists()? {
            return Err(invalid());
        }
        let mut store = Store {
            root,
            dir,
            previous: None,
        };
        let mut live = Following::default();
        match mode {
            FloorMode::Create(_) => {
                File::open(store.root.parent().ok_or_else(invalid)?)?.sync_all()?;
            }
            FloorMode::Resume(_) => {
                let data = store.read()?;
                let (prior, session) = decode(&data, feed.stream_id.raw())?;
                live = prior;
                feed.session_id = next_session(session)?;
                store.previous = Some(data);
            }
        }
        Ok(Self {
            live,
            store: Some(store),
        })
    }

    // Reserve a distinct session before a resumed runtime is exposed.
    pub(crate) fn reserve(&mut self, feed: FeedId) -> ServerResult<()> {
        if self.live.started
            && let Some(store) = &mut self.store
        {
            store.save(self.live, feed)?;
        }
        Ok(())
    }

    // Both transports judge a copy. No event, watermark or snapshot can use
    // a new start until the record and its directory are on stable storage.
    pub(crate) fn observe(&mut self, start: VenueStart, mut feed: FeedId) -> ServerResult<Verdict> {
        let mut next = self.live;
        let verdict = next.take(&start.venue, start.epoch);
        if next != self.live {
            if let Some(store) = &mut self.store {
                if verdict == Verdict::Newer {
                    feed.session_id = next_session(feed.session_id)?;
                }
                store.save(next, feed)?;
            }
            self.live = next;
        }
        Ok(verdict)
    }
}

type Record = [u8; 56];
struct Store {
    root: PathBuf,
    dir: File,
    previous: Option<Record>,
}

fn invalid() -> ServerError {
    ServerError::InvalidState("invalid, incomplete or mismatched Planck floor")
}

fn crc(bytes: &[u8]) -> u32 {
    let mut c = !0u32;
    for b in bytes {
        c ^= u32::from(*b);
        for _ in 0..8 {
            c = (c >> 1) ^ if c & 1 == 0 { 0 } else { 0x82f63b78 };
        }
    }
    !c
}

fn encode(live: Following, feed: FeedId) -> Record {
    let mut b = [0; 56];
    b[..8].copy_from_slice(b"MWFLOOR1");
    b[8..12].copy_from_slice(&feed.stream_id.raw().to_le_bytes());
    b[12..20].copy_from_slice(&feed.session_id.raw().to_le_bytes());
    b[20..44].copy_from_slice(&live.venue.to_bytes());
    b[44..52].copy_from_slice(&live.epoch.to_le_bytes());
    let sum = crc(&b[..52]);
    b[52..].copy_from_slice(&sum.to_le_bytes());
    b
}

fn decode(b: &Record, stream: u32) -> ServerResult<(Following, SessionId)> {
    if &b[..8] != b"MWFLOOR1"
        || b[8..12] != stream.to_le_bytes()
        || b[52..] != crc(&b[..52]).to_le_bytes()
    {
        return Err(invalid());
    }
    let venue = VenueId::from_bytes(&b[20..44]).ok_or_else(invalid)?;
    if !venue.managed() || venue.generation == 0 {
        return Err(invalid());
    }
    let epoch = u64::from_le_bytes(b[44..52].try_into().unwrap());
    let session = SessionId::new(u64::from_le_bytes(b[12..20].try_into().unwrap()));
    Ok((
        Following {
            venue,
            epoch,
            started: true,
            allow_unmanaged: false,
        },
        session,
    ))
}

impl Store {
    fn read(&self) -> ServerResult<Record> {
        let path = self.root.join("floor");
        let meta = path.symlink_metadata()?;
        if !meta.is_file() || meta.len() != 56 {
            return Err(invalid());
        }
        let mut b = [0; 56];
        File::open(path)?.read_exact(&mut b)?;
        Ok(b)
    }

    fn save(&mut self, live: Following, feed: FeedId) -> ServerResult<()> {
        let b = encode(live, feed);
        decode(&b, feed.stream_id.raw())?;
        let path = self.root.join("floor");
        if let Some(old) = self.previous {
            if self.read()? != old {
                return Err(invalid());
            }
        } else if path.try_exists()? {
            return Err(invalid());
        }
        let temp = self.root.join("next");
        let mut file = File::create_new(&temp)?;
        file.write_all(&b)?;
        file.sync_all()?;
        fs::rename(temp, path)?;
        self.dir.sync_all()?;
        self.previous = Some(b);
        Ok(())
    }
}

#[test]
fn floor_format() {
    use maxwell_core::StreamId;
    assert_eq!(crc(b"123456789"), 0xe3069283);
    let mut f = Following::default();
    f.take(
        &VenueId {
            history_high: 11,
            history_low: 12,
            generation: 1,
        },
        13,
    );
    let id = FeedId::new(StreamId::new(2), SessionId::new(8));
    let record = encode(f, id);
    assert_eq!(decode(&record, 2).unwrap(), (f, id.session_id));
    for range in [0..8, 20..36, 36..44] {
        let mut bad = record;
        bad[range].fill(0);
        let sum = crc(&bad[..52]);
        bad[52..].copy_from_slice(&sum.to_le_bytes());
        assert!(decode(&bad, 2).is_err());
    }
}
