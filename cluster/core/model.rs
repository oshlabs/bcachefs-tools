// SPDX-License-Identifier: GPL-2.0

//! The store in memory: what the seam asks of one (doc/cluster/store.md,
//! The seam), done in the plainest way. The simulator runs the cores on it,
//! and the native store is held against it.
//!
//! Nothing is durable before flush() makes it so, and crash() takes what is
//! not. A request that the contract does not allow is a bug of the core that
//! made it, and panics.
//!
//! A store has disks. The bytes of a blob are on as many of them as its group
//! keeps local copies, and are lost with the last of those. All else is
//! metadata, which a store keeps on two disks and does not lose
//! (doc/cluster/store.md, Dead disks and media errors).

use alloc::collections::{BTreeMap, VecDeque};
use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::mem;

use crate::ids::{Epoch, GroupId};
use crate::object::{Action, Batch, HashKey, Keys, Kind, NameHash, ObjectId, Version};
use crate::record::{self, Persist, RecordKey};
use crate::store::{
    Answer, Content, DataId, Entry, Event, Found, Loaded, Missing, NoSpace, Payload, Piece, Place, Request,
};
use crate::wire::{self, Bytes};

/// Objects are kept in the order of their hashes, as a backfill walks them.
type Name = (NameHash, ObjectId);

#[derive(Clone, PartialEq, Eq, Debug)]
enum Data {
    /// With the disks that its bytes are on, a bit each.
    Blob(Bytes, u8),
    Map(Keys),
}

/// How an object stands that is listed as missing.
#[derive(Clone, PartialEq, Eq, Debug)]
struct Lack {
    /// The log has passed none of the object's entries after this one, and
    /// an install is as of it or later.
    x:    u64,
    /// Where the next piece is to begin: below it the replica holds the
    /// object as the entries up to @x leave it. None if it holds nothing
    /// that it can keep.
    fill: Option<Place>,
}

#[derive(Clone, PartialEq, Eq, Debug)]
struct Group {
    key:        HashKey,
    /// The local copies that the bytes of a blob are kept in, and the epoch
    /// to say with that they are in place.
    copies:     u8,
    say:        Option<Epoch>,
    base:       u64,
    base_epoch: Epoch,
    /// An entry keeps the bytes of its write until it is applied.
    log:        VecDeque<(Entry, Option<Bytes>)>,
    applied:    u64,
    held:       BTreeMap<Name, (Version, Data)>,
    /// The missing set as far as it is listed.
    missing:    BTreeMap<Name, Lack>,
    /// Of a backfill. What hashes here or beyond is missing without being
    /// listed.
    cursor:     Option<NameHash>,
}

fn first(hash: NameHash) -> Name {
    (hash, ObjectId { kind: Kind::Blob, name: Bytes(Vec::new()) })
}

/// The disks for the bytes of a blob that are on @on: those of them that
/// work, @copies at the most, and of the others that work as many as that
/// leaves room for, from where the blob hashes on.
fn spread(on: u8, disks: u8, copies: u8, hash: NameHash) -> u8 {
    let mut on = on & disks;
    while on.count_ones() > copies as u32 {
        on &= on - 1;
    }
    let free: Vec<u8> = (0..8).map(|disk| 1 << disk).filter(|disk| disks & !on & disk != 0).collect();
    let more = disks.count_ones().min(copies as u32) - on.count_ones();
    let first = (hash.0 >> 16) as usize % free.len().max(1);
    free.iter().cycle().skip(first).take(more as usize).fold(on, |on, disk| on | disk)
}

/// What @held has from @from on, as far as @limit goes.
fn piece(held: Option<&(Version, Data)>, from: Place, limit: u32) -> Piece {
    assert!(limit > 0, "a piece of nothing");
    let limit = limit as usize;
    let (content, next) = match (held, &from) {
        (Some((version, Data::Blob(Bytes(data), _))), Place::Byte(at)) => {
            let at = data.len().min(*at as usize);
            let end = data.len().min(at.saturating_add(limit));
            let next = (end < data.len()).then_some(Place::Byte(end as u64));
            (Content::Blob(Some((*version, Bytes(data[at..end].to_vec())))), next)
        }
        (Some((version, Data::Map(keys))), Place::Key(from)) => {
            let (mut size, mut taken, mut next) = (0, Keys::new(), None);
            for (key, held) in keys.range(from.clone()..) {
                size += key.0.len() + held.1.0.len();
                if size > limit && !taken.is_empty() {
                    next = Some(Place::Key(key.clone()));
                    break;
                }
                taken.insert(key.clone(), held.clone());
            }
            (Content::Map(Some((*version, taken))), next)
        }
        (None, Place::Byte(_)) => (Content::Blob(None), None),
        (None, Place::Key(_)) => (Content::Map(None), None),
        (Some(_), _) => unreachable!("a place of its kind"),
    };
    Piece { from, content, next }
}

/// The first @limit of @names, and then those that hash as the last of them
/// does: a cursor is a hash, and cannot stop between them.
fn page<T>(names: impl Iterator<Item = (Name, T)>, limit: u32) -> (Vec<(ObjectId, T)>, Option<NameHash>) {
    assert!(limit > 0, "a page of nothing");
    let (mut page, mut last) = (Vec::new(), None);
    for ((hash, object), of) in names {
        if page.len() >= limit as usize && last != Some(hash) {
            return (page, Some(hash));
        }
        page.push((object, of));
        last = Some(hash);
    }
    (page, None)
}

impl Group {
    fn end(&self) -> u64 {
        self.base + self.log.len() as u64
    }

    fn span(&self) -> String {
        format!("the log has the entries after {} up to {}, and {} is applied", self.base, self.end(), self.applied)
    }

    fn name(&self, object: ObjectId) -> Name {
        (object.hash(&self.key), object)
    }

    fn whole(&self, name: &Name) -> bool {
        !self.missing.contains_key(name) && self.cursor.is_none_or(|cursor| name.0 < cursor)
    }

    /// @name is missing as of @x, and the replica holds nothing of it that it
    /// can keep.
    fn lost(&mut self, id: GroupId, name: Name, x: u64, events: &mut Vec<Event>) {
        if self.missing.insert(name.clone(), Lack { x, fill: None }).is_none() {
            events.push(Event::Whole(id, name.1, false));
        }
    }

    /// The entry @x has passed @name, which is not whole, and has left what
    /// is filled of it as that entry leaves it.
    fn passed(&mut self, id: GroupId, name: Name, x: u64, events: &mut Vec<Event>) {
        match self.missing.get_mut(&name) {
            Some(lack) => lack.x = x,
            None => self.lost(id, name, x, events),
        }
    }

    fn found(&mut self, id: GroupId, name: Name, events: &mut Vec<Event>) {
        if self.missing.remove(&name).is_some() {
            events.push(Event::Whole(id, name.1, true));
        }
    }

    /// The bytes of each blob go to the disks that work. A blob that is on
    /// none of them is lost: it is missing as of what is applied, as one
    /// that was found to differ (4.5).
    fn place(&mut self, id: GroupId, disks: u8, events: &mut Vec<Event>) {
        let (copies, mut gone) = (self.copies, Vec::new());
        for (name, (_, data)) in &mut self.held {
            match data {
                Data::Blob(_, on) if *on & disks != 0 => *on = spread(*on, disks, copies, name.0),
                Data::Blob(..) => gone.push(name.clone()),
                Data::Map(_) => {}
            }
        }
        for name in gone {
            self.held.remove(&name);
            self.lost(id, name, self.applied, events);
        }
        if disks.count_ones() >= copies as u32
            && let Some(epoch) = self.say.take()
        {
            events.push(Event::Copies(id, epoch));
        }
    }

    fn apply(&mut self, id: GroupId, seq: u64, disks: u8, events: &mut Vec<Event>) {
        let (entry, payload) = &mut self.log[(seq - self.base - 1) as usize];
        let (object, action, payload) = (entry.object(), entry.action, payload.take());
        let version = Version { epoch: entry.epoch, seq };
        let name = self.name(object);
        let whole = self.whole(&name);
        let on = spread(0, disks, self.copies, name.0);
        match (action, payload) {
            (Action::Refused { .. }, _) => {}
            (Action::Delete { .. }, _) => {
                self.held.remove(&name);
                self.found(id, name, events);
            }
            (Action::Put, Some(bytes)) => {
                self.held.insert(name.clone(), (version, Data::Blob(bytes, on)));
                self.found(id, name, events);
            }
            (Action::Write { at }, Some(bytes)) if whole => {
                let blob = self.held.entry(name).or_insert((version, Data::Blob(Bytes(Vec::new()), on)));
                let Data::Blob(Bytes(data), _) = &mut blob.1 else { unreachable!("a blob") };
                let (at, end) = (at as usize, at as usize + bytes.0.len());
                data.resize(data.len().max(end), 0);
                data[at..end].copy_from_slice(&bytes.0);
                blob.0 = version;
            }
            // 4.3: of a blob that is being filled, the part that is filled
            // changes. A later piece has the rest as this entry leaves it
            (Action::Write { at }, Some(bytes)) => {
                let filled = self.missing.get(&name).is_some_and(|lack| lack.fill.is_some());
                if let Some((held, Data::Blob(Bytes(data), _))) = self.held.get_mut(&name).filter(|_| filled) {
                    let within = |at: usize| at.min(data.len());
                    let (at, end) = (within(at as usize), within(at as usize + bytes.0.len()));
                    data[at..end].copy_from_slice(&bytes.0[..end - at]);
                    *held = version;
                }
                self.passed(id, name, seq, events);
            }
            // What is not whole takes the keys all the same: the replica has
            // acknowledged them, and may be the only one left that did.
            (Action::Batch, Some(bytes)) => {
                let batch: Batch = wire::decode(&bytes.0, wire::VERSION).expect("a batch");
                let map = self.held.entry(name.clone()).or_insert((version, Data::Map(BTreeMap::new())));
                let Data::Map(keys) = &mut map.1 else { unreachable!("a map") };
                for (key, value) in batch {
                    match value {
                        Some(value) => keys.insert(key, (version, value)),
                        None => keys.remove(&key),
                    };
                }
                map.0 = version;
                if !whole {
                    self.passed(id, name, seq, events);
                }
            }
            // An entry without its bytes leaves nothing filled: what was is
            // the object as it was before
            _ => self.lost(id, name, seq, events),
        }
    }

    fn install(
        &mut self,
        id: GroupId,
        name: Bytes,
        as_of: u64,
        piece: Piece,
        disks: u8,
        events: &mut Vec<Event>,
    ) -> bool {
        let kind = piece.content.kind();
        let name = self.name(ObjectId { kind, name });
        assert!(as_of <= self.applied, "{:?} as of {as_of} is ahead: {}", name.1, self.span());
        // 4.3: a piece is taken where the one before it ended, and the first
        // one whatever the replica holds: with it the object begins anew
        let first = piece.from == Place::start(kind);
        let taken = |lack: &Lack| lack.x <= as_of && (first || lack.fill.as_ref() == Some(&piece.from));
        if !self.missing.get(&name).is_some_and(taken) {
            return false;
        }
        let version = match &piece.content {
            Content::Blob(blob) => blob.as_ref().map(|(version, _)| *version),
            Content::Map(map) => map.as_ref().map(|(version, _)| *version),
        };
        assert!(version.is_none_or(|version| version.seq <= as_of), "{:?} as of {as_of} is at {version:?}", name.1);
        // What is filled is the object as the entries leave it that the
        // replica has applied, and a piece that it takes is of the same
        let held = self.held.get(&name).map(|(version, _)| *version);
        assert!(first || held == version, "{:?} is filled at {held:?}, and a piece of it is at {version:?}", name.1);
        match piece.content {
            Content::Blob(None) | Content::Map(None) => {
                self.held.remove(&name);
            }
            Content::Blob(Some((version, bytes))) if first => {
                let on = spread(0, disks, self.copies, name.0);
                self.held.insert(name.clone(), (version, Data::Blob(bytes, on)));
            }
            Content::Blob(Some((_, bytes))) => {
                let Some((_, Data::Blob(Bytes(data), _))) = self.held.get_mut(&name) else {
                    unreachable!("a blob that is filled")
                };
                data.extend(bytes.0);
            }
            Content::Map(Some((version, keys))) if first => {
                self.held.insert(name.clone(), (version, Data::Map(keys)));
            }
            // The keys that the map holds from here on, batches have set
            // since its first piece: this one is as of them, and has them
            Content::Map(Some((_, keys))) => {
                let Some((_, Data::Map(map))) = self.held.get_mut(&name) else {
                    unreachable!("a map that is filled")
                };
                map.extend(keys);
            }
        }
        match piece.next {
            Some(next) => self.missing.get_mut(&name).expect("it is listed").fill = Some(next),
            None => self.found(id, name, events),
        }
        true
    }

    fn change(&mut self, id: GroupId, request: Request, disks: u8, events: &mut Vec<Event>) -> Answer {
        match request {
            Request::Copies { copies, say } => {
                (self.copies, self.say) = (copies, say);
                self.place(id, disks, events);
            }
            Request::Append { entries } => {
                for (entry, payload) in entries {
                    let bytes = match payload {
                        Payload::Inline(bytes) => Some(bytes),
                        Payload::Absent => None,
                        Payload::Staged(data) => unreachable!("{data:?} is taken when the append is asked for"),
                    };
                    self.log.push_back((entry, bytes));
                }
            }
            Request::Truncate { end } => {
                assert!(self.applied <= end && end <= self.end(), "no tail after {end}: {}", self.span());
                self.log.truncate((end - self.base) as usize);
            }
            Request::Restart { base, epoch } => {
                assert!(self.applied <= base, "no log to begin again after {base}: {}", self.span());
                self.log.clear();
                (self.base, self.base_epoch, self.applied) = (base, epoch, base);
                // No source that has applied less can fill this replica (G12).
                self.missing.values_mut().for_each(|lack| *lack = Lack { x: base, fill: None });
                self.cursor = Some(NameHash(0));
            }
            Request::Apply { upto } => {
                assert!(upto <= self.end(), "no entry {upto} to apply: {}", self.span());
                while self.applied < upto {
                    self.applied += 1;
                    self.apply(id, self.applied, disks, events);
                }
            }
            Request::Differs { object } => {
                let name = self.name(object);
                self.lost(id, name, self.applied, events);
            }
            Request::Install { name, as_of, piece } => {
                return Answer::Installed(self.install(id, name, as_of, piece, disks, events));
            }
            Request::Scanned { upto } => {
                let cursor = self.cursor.expect("a backfill");
                assert!(upto.is_none_or(|upto| cursor <= upto), "a cursor at {cursor:?} that goes back to {upto:?}");
                self.cursor = upto;
            }
            Request::Trim { upto } => {
                assert!(self.base <= upto && upto <= self.applied, "no head up to {upto}: {}", self.span());
                if let Some((last, _)) = self.log.drain(..(upto - self.base) as usize).next_back() {
                    (self.base, self.base_epoch) = (upto, last.epoch);
                }
            }
            _ => unreachable!("a change"),
        }
        Answer::Done
    }

    fn find(&self, kind: Kind, name: Bytes) -> Found<&(Version, Data)> {
        let name = self.name(ObjectId { kind, name });
        if self.whole(&name) { Ok(self.held.get(&name)) } else { Err(Missing) }
    }

    fn read(&self, request: Request) -> Answer {
        match request {
            Request::Load => Answer::Loaded(Loaded {
                base:       self.base,
                base_epoch: self.base_epoch,
                end:        self.end(),
                applied:    self.applied,
                cursor:     self.cursor,
            }),
            Request::ReadLog { after, upto, payloads } => {
                assert!(
                    self.base <= after && after <= upto && upto <= self.end(),
                    "no entries after {after} up to {upto}: {}",
                    self.span()
                );
                let entries = self.log.range((after - self.base) as usize..(upto - self.base) as usize);
                Answer::Log(entries.map(|(entry, bytes)| (entry.clone(), bytes.clone().filter(|_| payloads))).collect())
            }
            Request::Read { name, at, len } => Answer::Read(self.find(Kind::Blob, name).map(|blob| {
                blob.map(|(version, data)| {
                    let Data::Blob(Bytes(data), _) = data else { unreachable!("a blob") };
                    let within = |at: u64| data.len().min(at as usize);
                    (Bytes(data[within(at)..within(at.saturating_add(len))].to_vec()), data.len() as u64, *version)
                })
            })),
            Request::Stat { object } => Answer::Stat(self.find(object.kind, object.name).map(|held| {
                held.map(|(version, data)| match data {
                    Data::Blob(bytes, _) => (*version, bytes.0.len() as u64),
                    Data::Map(keys) => (*version, keys.len() as u64),
                })
            })),
            Request::Versions { object, keys } => Answer::Versions(self.find(object.kind, object.name).map(|held| {
                held.map(|(version, data)| {
                    let of = |key: &Bytes| match data {
                        Data::Map(held) => held.get(key).map(|(version, _)| *version),
                        Data::Blob(..) => None,
                    };
                    (*version, keys.iter().map(of).collect())
                })
            })),
            Request::Get { name, keys } => Answer::Got(self.find(Kind::Map, name).map(|map| {
                map.map(|(_, data)| {
                    let Data::Map(held) = data else { unreachable!("a map") };
                    keys.iter().map(|key| held.get(key).cloned()).collect()
                })
            })),
            Request::ScanKeys { name, from, to, limit } => Answer::Keys(self.find(Kind::Map, name).map(|map| {
                map.map(|(_, data)| {
                    let Data::Map(held) = data else { unreachable!("a map") };
                    let mut keys = held.range(from..).take_while(|(key, _)| to.as_ref().is_none_or(|to| *key < to));
                    let page = keys.by_ref().take(limit as usize).map(|(key, held)| (key.clone(), held.clone()));
                    (page.collect(), keys.next().is_some())
                })
            })),
            Request::Fetch { object, from, limit } => {
                assert_eq!(object.kind, from.kind(), "{object:?} has no {from:?}");
                let held = self.find(object.kind, object.name);
                Answer::Fetched(held.map(|held| (self.applied, piece(held, from, limit))))
            }
            Request::Scan { from, limit } => {
                let mut names: BTreeMap<&Name, Result<Version, Missing>> =
                    self.held.range(first(from)..).map(|(name, (version, _))| (name, Ok(*version))).collect();
                names.extend(self.missing.range(first(from)..).map(|(name, _)| (name, Err(Missing))));
                let (objects, next) = page(names.into_iter().map(|(name, version)| (name.clone(), version)), limit);
                Answer::Scan { as_of: self.applied, objects, next }
            }
            Request::Missing { from, limit } => {
                let (names, next) = page(self.missing.range(first(from)..).map(|(name, _)| (name.clone(), ())), limit);
                Answer::Missing(names.into_iter().map(|(object, ())| object).collect(), next)
            }
            _ => unreachable!("a read"),
        }
    }
}

#[derive(Clone, PartialEq, Eq, Debug)]
struct State {
    groups:  BTreeMap<GroupId, Group>,
    records: BTreeMap<RecordKey, Vec<u8>>,
    /// The disks that work, a bit each.
    disks:   u8,
}

impl State {
    fn place(&mut self, events: &mut Vec<Event>) {
        let disks = self.disks;
        self.groups.iter_mut().for_each(|(id, group)| group.place(*id, disks, events));
    }

    fn change(&mut self, id: GroupId, request: Request, events: &mut Vec<Event>) -> Answer {
        let disks = self.disks;
        match request {
            Request::Create { key, copies } => {
                let group = Group {
                    key,
                    copies,
                    say: None,
                    base: 0,
                    base_epoch: Epoch(0),
                    log: VecDeque::new(),
                    applied: 0,
                    held: BTreeMap::new(),
                    missing: BTreeMap::new(),
                    cursor: None,
                };
                assert!(self.groups.insert(id, group).is_none(), "{id:?} is here already");
                Answer::Done
            }
            Request::Drop => {
                self.groups.remove(&id).expect("a replica to drop");
                Answer::Done
            }
            request => self.groups.get_mut(&id).expect("a replica").change(id, request, disks, events),
        }
    }
}

enum Asked {
    /// With its number among the changes of its group that a flush is
    /// reported of.
    Change(GroupId, Request, Option<u64>),
    Persist(Persist),
}

pub struct Model {
    now:     State,
    durable: State,
    /// What is not durable yet, in the order it was asked for.
    asked:   VecDeque<Asked>,
    staged:  BTreeMap<DataId, (GroupId, ObjectId, Bytes)>,
    /// Never used twice, so that bytes staged before a crash are not taken
    /// for those staged after it.
    data:    u32,
    /// For each group, the appends, truncations and restarts it was asked
    /// for since the node started.
    counted: BTreeMap<GroupId, u64>,
    events:  Vec<Event>,
    full:    bool,
}

impl Default for Model {
    fn default() -> Model {
        Model::new(1)
    }
}

impl Model {
    /// A store of so many disks, eight at the most.
    pub fn new(disks: u8) -> Model {
        assert!((1..=8).contains(&disks), "a store of {disks} disks");
        let state = State { groups: BTreeMap::new(), records: BTreeMap::new(), disks: u8::MAX >> (8 - disks) };
        Model {
            now:     state.clone(),
            durable: state,
            asked:   VecDeque::new(),
            staged:  BTreeMap::new(),
            data:    0,
            counted: BTreeMap::new(),
            events:  Vec::new(),
            full:    false,
        }
    }

    pub fn request(&mut self, group: GroupId, mut request: Request) -> Answer {
        match &mut request {
            Request::Stage { object, payload } => {
                assert!(self.now.groups.contains_key(&group), "no replica of {group:?} to stage for");
                if self.full {
                    return Answer::Staged(Err(NoSpace));
                }
                self.data += 1;
                self.staged.insert(DataId(self.data), (group, object.clone(), mem::take(payload)));
                return Answer::Staged(Ok(DataId(self.data)));
            }
            Request::Load
            | Request::ReadLog { .. }
            | Request::Read { .. }
            | Request::Stat { .. }
            | Request::Versions { .. }
            | Request::Get { .. }
            | Request::ScanKeys { .. }
            | Request::Fetch { .. }
            | Request::Scan { .. }
            | Request::Missing { .. } => return self.read(group, request),
            Request::Append { entries } => {
                for (entry, payload) in entries {
                    if let Payload::Staged(data) = payload {
                        let (of, object, bytes) = self.staged.remove(data).expect("staged bytes");
                        assert_eq!((of, object), (group, entry.object()), "{data:?} was staged for another object");
                        *payload = Payload::Inline(bytes);
                    }
                }
            }
            Request::Drop => {
                self.staged.retain(|_, (of, ..)| *of != group);
                self.counted.remove(&group);
            }
            _ => {}
        }

        let counted = matches!(request, Request::Append { .. } | Request::Truncate { .. } | Request::Restart { .. });
        let counted = counted.then(|| {
            let counted = self.counted.entry(group).or_default();
            *counted += 1;
            *counted
        });
        let told = self.events.len();
        let answer = self.now.change(group, request.clone(), &mut self.events);
        // A replica says that it is whole, or done with its backfill, or
        // that it keeps more copies, only of what a crash cannot take back.
        // And one that is dropped is not there to be told of: the next of
        // its group counts from nothing.
        let whole = matches!(request, Request::Apply { .. } | Request::Install { .. }) && self.events.len() > told;
        let durably = whole || matches!(request, Request::Scanned { .. } | Request::Copies { .. } | Request::Drop);
        let dropped = request == Request::Drop;
        self.asked.push_back(Asked::Change(group, request, counted));
        if durably {
            self.flush(self.asked.len());
        }
        if dropped {
            let of_it = |event: &Event| {
                matches!(event, Event::Flushed(of, _) | Event::Whole(of, ..) | Event::Copies(of, _) if *of == group)
            };
            self.events.retain(|event| !of_it(event));
        }
        answer
    }

    /// A request that changes nothing.
    pub fn read(&self, group: GroupId, request: Request) -> Answer {
        self.now.groups.get(&group).expect("a replica").read(request)
    }

    /// The same of what a crash would leave, if that has the replica.
    pub fn read_durable(&self, group: GroupId, request: Request) -> Option<Answer> {
        Some(self.durable.groups.get(&group)?.read(request))
    }

    pub fn persist(&mut self, persist: Persist) {
        record::apply(&mut self.now.records, &persist.ops);
        self.asked.push_back(Asked::Persist(persist));
    }

    pub fn records(&self) -> &BTreeMap<RecordKey, Vec<u8>> {
        &self.now.records
    }

    pub fn groups(&self) -> impl Iterator<Item = GroupId> + '_ {
        self.now.groups.keys().copied()
    }

    /// What the store has to tell since this was last asked.
    pub fn events(&mut self) -> Vec<Event> {
        mem::take(&mut self.events)
    }

    /// How many changes and persists are not durable yet.
    pub fn asked(&self) -> usize {
        self.asked.len()
    }

    /// The first @upto of them become durable.
    pub fn flush(&mut self, upto: usize) {
        let (mut persisted, mut flushed) = (None, BTreeMap::new());
        for asked in self.asked.drain(..upto) {
            match asked {
                Asked::Change(group, request, counted) => {
                    flushed.extend(counted.map(|counted| (group, counted)));
                    self.durable.change(group, request, &mut Vec::new());
                }
                Asked::Persist(persist) => {
                    record::apply(&mut self.durable.records, &persist.ops);
                    persisted = Some(persist.seq);
                }
            }
        }
        self.events.extend(persisted.map(Event::Persisted));
        self.events.extend(flushed.into_iter().map(|(group, counted)| Event::Flushed(group, counted)));
    }

    /// The node stops as it is, and starts again with what was durable.
    pub fn crash(&mut self) {
        self.now = self.durable.clone();
        self.asked.clear();
        self.staged.clear();
        self.counted.clear();
        self.events.clear();
    }

    /// The disks that work, a bit each.
    pub fn disks(&self) -> u8 {
        self.now.disks
    }

    /// The local copies that the replica of @group is to keep.
    pub fn copies(&self, group: GroupId) -> u8 {
        self.now.groups[&group].copies
    }

    /// What a fault does is one step with all that was asked before it: the
    /// store records a loss in a transaction of its own, and no crash brings
    /// the bytes back.
    fn fault(&mut self, does: impl FnOnce(&mut State, &mut Vec<Event>)) {
        self.flush(self.asked.len());
        does(&mut self.now, &mut self.events);
        self.durable = self.now.clone();
    }

    /// A disk dies. What it held is copied again from the disks that work,
    /// which here takes no time.
    pub fn fail(&mut self, disk: u8) {
        self.fault(|state, events| {
            state.disks &= !(1 << disk);
            assert!(state.disks != 0, "a store that has lost its last disk is a node that is gone");
            state.place(events);
        });
    }

    /// An empty disk takes the place of one that died.
    pub fn replace(&mut self, disk: u8) {
        self.fault(|state, events| {
            state.disks |= 1 << disk;
            state.place(events);
        });
    }

    /// A media error in a blob of which the store has no good copy.
    pub fn lose(&mut self, group: GroupId, name: Bytes) {
        self.fault(|state, events| {
            let replica = state.groups.get_mut(&group).expect("a replica");
            let (name, applied) = (replica.name(ObjectId { kind: Kind::Blob, name }), replica.applied);
            if replica.held.remove(&name).is_some() {
                replica.lost(group, name, applied, events);
            }
        });
    }

    /// While it is full, the store stages nothing.
    pub fn full(&mut self, full: bool) {
        self.full = full;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::PoolId;
    use crate::object::RequestId;
    use crate::rand::Rng;
    use crate::record::{kind, RecordOp};

    const G: GroupId = GroupId { pool: PoolId(1), index: 0 };
    const KEY: HashKey = HashKey([7; 16]);

    fn bytes(of: &str) -> Bytes {
        Bytes(of.as_bytes().to_vec())
    }

    fn blob(name: &str) -> ObjectId {
        ObjectId { kind: Kind::Blob, name: bytes(name) }
    }

    fn map(name: &str) -> ObjectId {
        ObjectId { kind: Kind::Map, name: bytes(name) }
    }

    fn v(seq: u64) -> Version {
        Version { epoch: Epoch(1), seq }
    }

    fn entry(epoch: u64, name: &str, action: Action) -> Entry {
        Entry { epoch: Epoch(epoch), request: RequestId { client: 1, number: 0 }, name: bytes(name), action }
    }

    fn batch(keys: &[(&str, Option<&str>)]) -> Bytes {
        let batch: Batch = keys.iter().map(|(key, value)| (bytes(key), value.map(bytes))).collect();
        Bytes(wire::encode(&batch, wire::VERSION))
    }

    fn keys(of: &[(&str, u64, &str)]) -> Keys {
        of.iter().map(|(key, seq, value)| (bytes(key), (v(*seq), bytes(value)))).collect()
    }

    const DELETE: Action = Action::Delete { kind: Kind::Blob };

    /// An object in one piece.
    fn whole(content: Content) -> Piece {
        Piece { from: Place::start(content.kind()), content, next: None }
    }

    /// All of @object.
    fn fetch(object: ObjectId) -> Request {
        Request::Fetch { from: Place::start(object.kind), object, limit: u32::MAX }
    }

    /// The bytes of a blob from @at on, as entry @seq left it. The next piece
    /// begins at @next.
    fn part(at: u64, data: &str, seq: u64, next: Option<u64>) -> Piece {
        let content = Content::Blob(Some((v(seq), bytes(data))));
        Piece { from: Place::Byte(at), content, next: next.map(Place::Byte) }
    }

    /// The keys of a map from @from on, as entry @seq left it. The next piece
    /// begins at @next.
    fn some(from: &str, seq: u64, of: &[(&str, u64, &str)], next: Option<&str>) -> Piece {
        let next = next.map(|key| Place::Key(bytes(key)));
        Piece { from: Place::Key(bytes(from)), content: Content::Map(Some((v(seq), keys(of)))), next }
    }

    /// A store with a replica of G.
    struct Bench(Model);

    impl Bench {
        fn new() -> Bench {
            let mut model = Model::default();
            model.request(G, Request::Create { key: KEY, copies: 1 });
            Bench(model)
        }

        fn ask(&mut self, request: Request) -> Answer {
            self.0.request(G, request)
        }

        fn group(&self) -> &Group {
            &self.0.now.groups[&G]
        }

        fn append(&mut self, name: &str, action: Action, payload: Option<Bytes>) -> u64 {
            let payload = payload.map_or(Payload::Absent, Payload::Inline);
            self.ask(Request::Append { entries: vec![(entry(1, name, action), payload)] });
            self.group().end()
        }

        /// Appends an entry, with its bytes or without, and applies the log.
        fn run(&mut self, name: &str, action: Action, payload: Option<Bytes>) -> u64 {
            let seq = self.append(name, action, payload);
            self.ask(Request::Apply { upto: seq });
            seq
        }

        fn put(&mut self, name: &str, data: &str) -> u64 {
            self.run(name, Action::Put, Some(bytes(data)))
        }

        fn read(&mut self, name: &str) -> Found<(Bytes, Version)> {
            match self.ask(Request::Read { name: bytes(name), at: 0, len: u64::MAX }) {
                Answer::Read(blob) => blob.map(|blob| blob.map(|(data, _, version)| (data, version))),
                other => panic!("{other:?} to a read"),
            }
        }

        /// Whether the replica takes @piece of the object @name.
        fn takes(&mut self, name: &str, as_of: u64, piece: Piece) -> bool {
            self.ask(Request::Install { name: bytes(name), as_of, piece }) == Answer::Installed(true)
        }

        fn install(&mut self, name: &str, as_of: u64, content: Content) -> bool {
            self.takes(name, as_of, whole(content))
        }

        /// The bytes that the replica holds of the blob @name, whole or not.
        fn bytes(&self, name: &str) -> Bytes {
            match &self.group().held[&self.group().name(blob(name))].1 {
                Data::Blob(bytes, _) => bytes.clone(),
                Data::Map(_) => panic!("a map"),
            }
        }

        fn stage(&mut self, name: &str, data: &str) -> Result<DataId, NoSpace> {
            match self.ask(Request::Stage { object: blob(name), payload: bytes(data) }) {
                Answer::Staged(staged) => staged,
                other => panic!("{other:?} to staging"),
            }
        }

        fn missing(&mut self) -> Vec<ObjectId> {
            match self.ask(Request::Missing { from: NameHash(0), limit: u32::MAX }) {
                Answer::Missing(names, None) => names,
                other => panic!("{other:?} for the missing set"),
            }
        }

        fn events(&mut self) -> Vec<Event> {
            self.0.events()
        }

        /// What the store has said of objects.
        fn told(&mut self) -> Vec<Event> {
            self.events().into_iter().filter(|event| matches!(event, Event::Whole(..))).collect()
        }
    }

    fn has(data: &str, seq: u64) -> Found<(Bytes, Version)> {
        Ok(Some((bytes(data), v(seq))))
    }

    #[test]
    fn a_read_shows_what_the_changes_before_it_have_made() {
        let mut b = Bench::new();
        assert_eq!(b.read("a"), Ok(None));
        let put = b.append("a", Action::Put, Some(bytes("hello")));
        assert_eq!(b.read("a"), Ok(None));
        assert_eq!(b.ask(fetch(blob("a"))), Answer::Fetched(Ok((0, whole(Content::Blob(None))))));
        b.ask(Request::Apply { upto: put });
        assert_eq!(b.read("a"), has("hello", 1));

        b.run("a", Action::Write { at: 3 }, Some(bytes("p!!")));
        assert_eq!(b.read("a"), has("help!!", 2));
        let part = |b: &mut Bench, at, len| b.ask(Request::Read { name: bytes("a"), at, len });
        assert_eq!(part(&mut b, 1, 3), Answer::Read(Ok(Some((bytes("elp"), 6, v(2))))));
        assert_eq!(part(&mut b, 4, 100), Answer::Read(Ok(Some((bytes("!!"), 6, v(2))))));
        assert_eq!(part(&mut b, 9, u64::MAX), Answer::Read(Ok(Some((bytes(""), 6, v(2))))));
        assert_eq!(b.ask(Request::Stat { object: blob("a") }), Answer::Stat(Ok(Some((v(2), 6)))));
        assert_eq!(b.ask(Request::Stat { object: map("a") }), Answer::Stat(Ok(None)));

        b.run("a", DELETE, None);
        assert_eq!((b.read("a"), b.ask(Request::Stat { object: blob("a") })), (Ok(None), Answer::Stat(Ok(None))));

        // A write makes its blob, with zeroes up to where it begins
        b.run("b", Action::Write { at: 2 }, Some(bytes("x")));
        assert_eq!(b.read("b"), has("\0\0x", 4));
        assert_eq!(b.events(), []);
    }

    #[test]
    fn a_batch_sets_and_deletes_keys_and_a_key_has_the_version_that_set_it() {
        let mut b = Bench::new();
        b.run("m", Action::Batch, Some(batch(&[("a", Some("1")), ("b", Some("2")), ("c", Some("3"))])));
        b.run("m", Action::Batch, Some(batch(&[("a", None), ("b", Some("two")), ("z", None)])));

        let get = Request::Get { name: bytes("m"), keys: ["a", "b", "c", "d"].map(bytes).into() };
        let got = vec![None, Some((v(2), bytes("two"))), Some((v(1), bytes("3"))), None];
        assert_eq!(b.ask(get.clone()), Answer::Got(Ok(Some(got))));
        assert_eq!(b.ask(Request::Stat { object: map("m") }), Answer::Stat(Ok(Some((v(2), 2)))));
        let versions = |b: &mut Bench, object: ObjectId| {
            b.ask(Request::Versions { object, keys: ["a", "b", "c"].map(bytes).into() })
        };
        assert_eq!(versions(&mut b, map("m")), Answer::Versions(Ok(Some((v(2), vec![None, Some(v(2)), Some(v(1))])))));
        assert_eq!(versions(&mut b, map("none")), Answer::Versions(Ok(None)));
        // A blob has no keys
        b.put("m", "blob");
        assert_eq!(versions(&mut b, blob("m")), Answer::Versions(Ok(Some((v(3), vec![None; 3])))));
        b.run("m", DELETE, None);

        let scan = |b: &mut Bench, from: &str, to: Option<&str>, limit| {
            b.ask(Request::ScanKeys { name: bytes("m"), from: bytes(from), to: to.map(bytes), limit })
        };
        let (two, three) = (("b", 2, "two"), ("c", 1, "3"));
        assert_eq!(scan(&mut b, "", None, 1), Answer::Keys(Ok(Some((keys(&[two]), true)))));
        assert_eq!(scan(&mut b, "", None, 2), Answer::Keys(Ok(Some((keys(&[two, three]), false)))));
        assert_eq!(scan(&mut b, "bb", None, 9), Answer::Keys(Ok(Some((keys(&[three]), false)))));
        assert_eq!(scan(&mut b, "a", Some("c"), 9), Answer::Keys(Ok(Some((keys(&[two]), false)))));
        assert_eq!(scan(&mut b, "a", Some("b"), 9), Answer::Keys(Ok(Some((keys(&[]), false)))));

        // The blob of that name is another object
        assert_eq!(b.read("m"), Ok(None));
        assert!(matches!(b.ask(get.clone()), Answer::Got(Ok(Some(_)))));

        // A map with no key left is a map still
        b.run("m", Action::Batch, Some(batch(&[("b", None), ("c", None)])));
        assert_eq!(b.ask(Request::Stat { object: map("m") }), Answer::Stat(Ok(Some((v(5), 0)))));
        b.run("m", Action::Delete { kind: Kind::Map }, None);
        assert_eq!(b.ask(get), Answer::Got(Ok(None)));
    }

    #[test]
    fn a_log_is_cut_at_its_tail_and_trimmed_at_its_head() {
        let mut b = Bench::new();
        let entries: Vec<_> = [1, 1, 2, 2, 3].into_iter().map(|epoch| entry(epoch, "a", Action::Put)).collect();
        b.ask(Request::Append { entries: entries.iter().map(|e| (e.clone(), Payload::Inline(bytes("x")))).collect() });
        b.ask(Request::Apply { upto: 3 });
        let loaded = |b: &mut Bench| match b.ask(Request::Load) {
            Answer::Loaded(Loaded { base, base_epoch, end, applied, cursor: None }) => {
                (base, base_epoch.0, end, applied)
            }
            other => panic!("{other:?}"),
        };
        assert_eq!(loaded(&mut b), (0, 0, 5, 3));
        assert_eq!(b.read("a"), Ok(Some((bytes("x"), Version { epoch: Epoch(2), seq: 3 }))));

        // An entry has its bytes until it is applied
        let log = |b: &mut Bench, after, upto, payloads| match b.ask(Request::ReadLog { after, upto, payloads }) {
            Answer::Log(log) => log,
            other => panic!("{other:?}"),
        };
        let with = |entry: &Entry, payload: Option<&str>| (entry.clone(), payload.map(bytes));
        assert_eq!(log(&mut b, 2, 4, true), [with(&entries[2], None), with(&entries[3], Some("x"))]);
        assert_eq!(log(&mut b, 2, 4, false), [with(&entries[2], None), with(&entries[3], None)]);
        assert_eq!(log(&mut b, 5, 5, true), []);

        b.ask(Request::Truncate { end: 4 });
        assert_eq!(loaded(&mut b), (0, 0, 4, 3));
        b.ask(Request::Trim { upto: 3 });
        assert_eq!(loaded(&mut b), (3, 2, 4, 3));
        b.ask(Request::Trim { upto: 3 });
        assert_eq!(loaded(&mut b), (3, 2, 4, 3));
        assert_eq!(log(&mut b, 3, 4, true), [with(&entries[3], Some("x"))]);

        // What is appended goes after the end that the cut left
        let last = [entry(4, "a", Action::Write { at: 1 }), entry(4, "a", DELETE)];
        b.ask(Request::Append { entries: last.map(|entry| (entry, Payload::Inline(bytes("y")))).into() });
        b.ask(Request::Truncate { end: 5 });
        assert_eq!(loaded(&mut b), (3, 2, 5, 3));
        b.ask(Request::Apply { upto: 5 });
        assert_eq!(b.read("a"), Ok(Some((bytes("xy"), Version { epoch: Epoch(4), seq: 5 }))));
        b.ask(Request::Trim { upto: 5 });
        assert_eq!(loaded(&mut b), (5, 4, 5, 5));
    }

    #[test]
    fn staged_bytes_are_those_of_the_entry_that_names_them() {
        let mut b = Bench::new();
        let (first, second) = (b.stage("a", "one").unwrap(), b.stage("b", "two").unwrap());
        assert_ne!(first, second);

        let entries = vec![
            (entry(1, "b", Action::Put), Payload::Staged(second)),
            (entry(1, "a", Action::Write { at: 1 }), Payload::Staged(first)),
        ];
        b.ask(Request::Append { entries });
        b.ask(Request::Apply { upto: 2 });
        assert_eq!((b.read("a"), b.read("b")), (has("\0one", 2), has("two", 1)));

        b.0.full(true);
        assert_eq!(b.stage("a", "more"), Err(NoSpace));
        b.0.full(false);
        assert!(b.stage("a", "more").is_ok_and(|third| third != first && third != second));
    }

    #[test]
    #[should_panic(expected = "staged bytes")]
    fn bytes_staged_before_a_crash_are_gone() {
        let mut b = Bench::new();
        b.0.flush(1);
        let data = b.stage("a", "one").unwrap();
        b.0.crash();
        b.ask(Request::Append { entries: vec![(entry(1, "a", Action::Put), Payload::Staged(data))] });
    }

    #[test]
    fn a_replica_is_dropped_with_all_it_has() {
        let mut b = Bench::new();
        b.0.request(H, Request::Create { key: KEY, copies: 1 });
        assert_eq!(b.0.groups().collect::<Vec<_>>(), [G, H]);
        let staged = b.stage("a", "mine").unwrap();
        let put = |payload| Request::Append { entries: vec![(entry(1, "a", Action::Put), payload)] };
        b.0.request(H, put(Payload::Inline(bytes("theirs"))));
        b.0.request(H, Request::Apply { upto: 1 });
        b.0.flush(b.0.asked());
        assert_eq!(b.events(), [Event::Flushed(H, 1)]);

        // It is gone when that is answered, and nothing more is told of it
        b.0.request(H, put(Payload::Absent));
        b.0.request(H, Request::Apply { upto: 2 });
        assert_eq!(b.events(), [Event::Whole(H, blob("a"), false), Event::Flushed(H, 2)]);
        b.0.request(H, Request::Differs { object: blob("b") });
        b.0.request(H, Request::Drop);
        assert_eq!((b.0.groups().collect::<Vec<_>>(), b.0.asked(), b.events()), (vec![G], 0, vec![]));
        b.ask(put(Payload::Staged(staged)));
        b.ask(Request::Apply { upto: 1 });
        assert_eq!(b.read("a"), has("mine", 1));

        // One that is made again has nothing, and counts from nothing
        b.0.request(H, Request::Create { key: KEY, copies: 1 });
        let empty = Loaded { base: 0, base_epoch: Epoch(0), end: 0, applied: 0, cursor: None };
        assert_eq!(b.0.request(H, Request::Load), Answer::Loaded(empty));
        assert_eq!(b.0.request(H, fetch(blob("a"))), Answer::Fetched(Ok((0, whole(Content::Blob(None))))));
        b.0.request(H, put(Payload::Inline(bytes("again"))));
        b.0.flush(b.0.asked());
        assert_eq!(b.events(), [Event::Flushed(G, 1), Event::Flushed(H, 1)]);

        b.0.request(H, Request::Drop);
        b.0.crash();
        assert_eq!(b.0.groups().collect::<Vec<_>>(), [G]);
    }

    #[test]
    #[should_panic(expected = "staged bytes")]
    fn bytes_staged_for_a_replica_go_when_it_is_dropped() {
        let mut b = Bench::new();
        let data = b.stage("a", "one").unwrap();
        b.ask(Request::Drop);
        b.ask(Request::Create { key: KEY, copies: 1 });
        b.ask(Request::Append { entries: vec![(entry(1, "a", Action::Put), Payload::Staged(data))] });
    }

    #[test]
    fn an_entry_without_its_bytes_leaves_what_it_touches_missing() {
        let mut b = Bench::new();
        b.put("a", "old");
        b.put("w", "whole");
        b.run("m", Action::Batch, Some(batch(&[("k", Some("1"))])));
        assert_eq!((b.missing(), b.events()), (vec![], vec![]));

        b.run("a", Action::Put, None);
        b.run("b", Action::Write { at: 0 }, None);
        b.run("m", Action::Batch, None);
        let lost = [blob("a"), blob("b"), map("m")];
        assert_eq!(b.told(), lost.clone().map(|object| Event::Whole(G, object, false)));
        let mut listed = b.missing();
        listed.sort();
        assert_eq!(listed, lost);

        assert_eq!((b.read("a"), b.read("b"), b.read("w")), (Err(Missing), Err(Missing), has("whole", 2)));
        for object in lost.clone() {
            assert_eq!(b.ask(Request::Stat { object: object.clone() }), Answer::Stat(Err(Missing)));
            let versions = Request::Versions { object: object.clone(), keys: vec![] };
            assert_eq!(b.ask(versions), Answer::Versions(Err(Missing)));
            assert_eq!(b.ask(fetch(object)), Answer::Fetched(Err(Missing)));
        }
        assert_eq!(b.ask(Request::Get { name: bytes("m"), keys: vec![bytes("k")] }), Answer::Got(Err(Missing)));
        let scan = Request::ScanKeys { name: bytes("m"), from: bytes(""), to: None, limit: 1 };
        assert_eq!(b.ask(scan), Answer::Keys(Err(Missing)));

        // What there is none of is whole, and so is what a delete took
        assert_eq!(b.ask(fetch(map("none"))), Answer::Fetched(Ok((6, whole(Content::Map(None))))));
        b.run("w", DELETE, None);
        assert_eq!(b.ask(fetch(blob("w"))), Answer::Fetched(Ok((7, whole(Content::Blob(None))))));
        assert_eq!(b.events(), []);
    }

    #[test]
    fn what_is_missing_takes_a_whole_put_or_a_delete_and_no_part() {
        let mut b = Bench::new();
        b.put("a", "aaaa");
        let x = b.run("a", Action::Write { at: 0 }, None);
        assert_eq!(b.told(), [Event::Whole(G, blob("a"), false)]);

        // A write changes nothing, and is the last entry that the blob did not get
        b.run("a", Action::Write { at: 0 }, Some(bytes("bb")));
        assert_eq!(b.group().held[&b.group().name(blob("a"))], (v(1), Data::Blob(bytes("aaaa"), 1)));
        assert_eq!((b.events(), b.read("a")), (vec![], Err(Missing)));
        assert!(!b.install("a", x, Content::Blob(Some((v(2), bytes("as of 2"))))));

        b.put("a", "new");
        assert_eq!((b.told(), b.read("a")), (vec![Event::Whole(G, blob("a"), true)], has("new", 4)));

        b.run("a", Action::Write { at: 0 }, None);
        b.run("a", DELETE, None);
        assert_eq!(b.told(), [Event::Whole(G, blob("a"), false), Event::Whole(G, blob("a"), true)]);
        assert_eq!((b.read("a"), b.missing()), (Ok(None), vec![]));
    }

    #[test]
    fn the_entry_of_a_write_that_was_refused_changes_nothing() {
        let mut b = Bench::new();
        b.put("a", "x");
        b.run("m", Action::Batch, Some(batch(&[("k", Some("1"))])));
        b.run("a", Action::Refused { kind: Kind::Blob }, None);
        b.run("m", Action::Refused { kind: Kind::Map }, None);
        let get = Request::Get { name: bytes("m"), keys: vec![bytes("k")] };
        assert_eq!((b.read("a"), b.ask(get)), (has("x", 1), Answer::Got(Ok(Some(vec![Some((v(2), bytes("1")))])))));
        // Nor does it make a blob, or a map
        b.run("b", Action::Refused { kind: Kind::Blob }, None);
        b.run("n", Action::Refused { kind: Kind::Map }, None);
        assert_eq!((b.read("b"), b.ask(Request::Stat { object: map("n") })), (Ok(None), Answer::Stat(Ok(None))));
        assert_eq!((b.missing(), b.events()), (vec![], vec![]));

        // What is missing stays missing as of the entry before
        let x = b.run("a", Action::Put, None);
        b.run("a", Action::Refused { kind: Kind::Blob }, None);
        assert_eq!(b.told(), [Event::Whole(G, blob("a"), false)]);
        assert!(b.install("a", x, Content::Blob(Some((v(x), bytes("y"))))));
    }

    #[test]
    fn a_map_that_is_missing_takes_the_keys_of_a_batch_and_stays_missing() {
        let mut b = Bench::new();
        b.run("m", Action::Batch, Some(batch(&[("a", Some("1")), ("b", Some("2"))])));
        let x = b.run("m", Action::Batch, None);
        b.run("m", Action::Batch, Some(batch(&[("b", None), ("c", Some("3"))])));
        assert_eq!(b.told(), [Event::Whole(G, map("m"), false)]);
        assert_eq!(b.group().held[&b.group().name(map("m"))], (v(3), Data::Map(keys(&[("a", 1, "1"), ("c", 3, "3")]))));
        assert_eq!(b.missing(), [map("m")]);

        let theirs = keys(&[("a", 2, "one"), ("c", 3, "3")]);
        assert!(!b.install("m", x, Content::Map(Some((v(2), keys(&[("a", 2, "one"), ("b", 1, "2")]))))));
        assert!(b.install("m", 3, Content::Map(Some((v(3), theirs.clone())))));
        let all = whole(Content::Map(Some((v(3), theirs))));
        assert_eq!(b.ask(fetch(map("m"))), Answer::Fetched(Ok((3, all))));
    }

    #[test]
    fn an_install_is_taken_for_what_is_missing_as_of_its_last_entry_or_later() {
        let mut b = Bench::new();
        b.put("a", "one");
        assert!(!b.install("a", 1, Content::Blob(Some((v(1), bytes("other"))))));
        assert_eq!(b.read("a"), has("one", 1));

        let x = b.run("a", Action::Put, None);
        b.put("b", "b");
        b.events();
        assert!(!b.install("a", x - 1, Content::Blob(Some((v(1), bytes("one"))))));
        assert_eq!((b.read("a"), b.events()), (Err(Missing), vec![]));
        assert!(b.install("a", x, Content::Blob(Some((v(2), bytes("two"))))));
        assert_eq!(b.events(), [Event::Whole(G, blob("a"), true), Event::Flushed(G, 3)]);
        assert_eq!(b.read("a"), has("two", 2));
        assert!(!b.install("a", 3, Content::Blob(Some((v(2), bytes("again"))))));
        assert_eq!(b.read("a"), has("two", 2));

        // That there is none is installed as anything else is
        let x = b.run("a", Action::Write { at: 0 }, None);
        assert!(!b.install("a", x - 1, Content::Blob(None)));
        assert!(b.install("a", x, Content::Blob(None)));
        assert_eq!((b.read("a"), b.missing()), (Ok(None), vec![]));
    }

    #[test]
    fn an_object_is_given_in_pieces_of_no_more_than_the_bytes_asked_for() {
        fn given(b: &mut Bench, object: ObjectId, from: Place, limit: u32) -> Piece {
            match b.ask(Request::Fetch { object, from, limit }) {
                Answer::Fetched(Ok((2, piece))) => piece,
                other => panic!("{other:?} of an object that is whole"),
            }
        }
        let mut b = Bench::new();
        b.put("a", "0123456789");
        let sized = [("a", Some("11")), ("b", Some("2")), ("c", Some("333")), ("d", Some(""))];
        b.run("m", Action::Batch, Some(batch(&sized)));

        let of_blob = |b: &mut Bench, at: u64, limit: u32| given(b, blob("a"), Place::Byte(at), limit);
        assert_eq!(of_blob(&mut b, 0, 4), part(0, "0123", 1, Some(4)));
        assert_eq!(of_blob(&mut b, 4, 4), part(4, "4567", 1, Some(8)));
        assert_eq!(of_blob(&mut b, 8, 4), part(8, "89", 1, None));
        assert_eq!(of_blob(&mut b, 6, 4), part(6, "6789", 1, None));
        assert_eq!(of_blob(&mut b, 0, u32::MAX), part(0, "0123456789", 1, None));
        // At its end, and after it, there is no more of it
        assert_eq!(of_blob(&mut b, 10, 4), part(10, "", 1, None));
        assert_eq!(of_blob(&mut b, 12, 4), part(12, "", 1, None));

        // Of a map, the bytes of the keys and of their values; and one key,
        // whatever it has
        let of_map = |b: &mut Bench, from: &str, limit: u32| given(b, map("m"), Place::Key(bytes(from)), limit);
        let [k1, k2, k3, k4] = [("a", 2, "11"), ("b", 2, "2"), ("c", 2, "333"), ("d", 2, "")];
        assert_eq!(of_map(&mut b, "", 5), some("", 2, &[k1, k2], Some("c")));
        assert_eq!(of_map(&mut b, "c", 5), some("c", 2, &[k3, k4], None));
        assert_eq!(of_map(&mut b, "", 1), some("", 2, &[k1], Some("b")));
        assert_eq!(of_map(&mut b, "b0", 4), some("b0", 2, &[k3], Some("d")));
        assert_eq!(of_map(&mut b, "e", 4), some("e", 2, &[], None));

        // What is not there is one piece, from wherever it is asked for
        let none = Piece { from: Place::Byte(7), content: Content::Blob(None), next: None };
        assert_eq!(given(&mut b, blob("none"), Place::Byte(7), 1), none);
    }

    #[test]
    fn a_piece_is_taken_where_the_one_before_it_ended_and_the_last_makes_the_object_whole() {
        let mut b = Bench::new();
        b.put("a", "old");
        let x = b.run("a", Action::Put, None);
        b.events();
        // The replica holds nothing that this one follows
        assert!(!b.takes("a", x, part(4, "4567", 2, Some(8))));
        assert!(b.takes("a", x, part(0, "0123", 2, Some(4))));
        assert_eq!((b.read("a"), b.missing(), b.events()), (Err(Missing), vec![blob("a")], vec![]));
        // Nor one that begins before the end of what it holds, or after it
        assert!(!b.takes("a", x, part(2, "2345", 2, Some(6))));
        assert!(!b.takes("a", x, part(6, "67", 2, Some(8))));
        assert!(b.takes("a", x, part(4, "4567", 2, Some(8))));
        assert!(!b.takes("a", x, part(4, "4567", 2, Some(8))));
        assert!(b.takes("a", x, part(8, "89", 2, None)));
        assert_eq!((b.told(), b.read("a")), (vec![Event::Whole(G, blob("a"), true)], has("0123456789", 2)));
        assert!(!b.takes("a", x, part(0, "0123", 2, Some(4))));
    }

    #[test]
    fn with_its_first_piece_an_object_begins_anew() {
        let mut b = Bench::new();
        let x = b.run("a", Action::Put, None);
        assert!(b.takes("a", x, part(0, "ab", 1, Some(2))));
        assert!(b.takes("a", x, part(2, "cd", 1, Some(4))));
        // Whatever the replica holds of it
        assert!(b.takes("a", x, part(0, "AB", 1, Some(2))));
        assert!(!b.takes("a", x, part(4, "ef", 1, None)));
        assert!(b.takes("a", x, part(2, "CD", 1, None)));
        assert_eq!(b.read("a"), has("ABCD", 1));
    }

    #[test]
    fn a_write_changes_of_a_blob_that_is_being_filled_what_is_filled() {
        let mut b = Bench::new();
        let x = b.run("a", Action::Put, None);
        assert!(b.takes("a", x, part(0, "0123", 1, Some(4))));
        b.events();
        // 4.3: the entry is the last that the blob did not get, and what is
        // held of the blob is as that entry leaves it
        let y = b.run("a", Action::Write { at: 2 }, Some(bytes("wxyz")));
        assert_eq!((b.bytes("a"), b.told(), b.read("a")), (bytes("01wx"), vec![], Err(Missing)));
        // A piece of before the entry is too old, and one as of it follows
        assert!(!b.takes("a", x, part(4, "4567", 1, Some(8))));
        assert!(b.takes("a", y, part(4, "yz67", 2, Some(8))));
        // What is not filled yet comes with a later piece
        let z = b.run("a", Action::Write { at: 8 }, Some(bytes("XYZ")));
        assert_eq!(b.bytes("a"), bytes("01wxyz67"));
        assert!(b.takes("a", z, part(8, "XYZ", 3, None)));
        assert_eq!(b.read("a"), has("01wxyz67XYZ", 3));
    }

    #[test]
    fn what_is_filled_of_an_object_goes_when_it_is_lost_again() {
        for how in 0..4 {
            let mut b = Bench::new();
            let x = b.run("a", Action::Put, None);
            assert!(b.takes("a", x, part(0, "0123", 1, Some(4))));
            let x = match how {
                0 => b.run("a", Action::Write { at: 0 }, None),
                1 => {
                    b.ask(Request::Differs { object: blob("a") });
                    x
                }
                2 => {
                    b.0.lose(G, bytes("a"));
                    x
                }
                _ => {
                    b.ask(Request::Restart { base: x, epoch: Epoch(1) });
                    x
                }
            };
            assert!(!b.takes("a", x, part(4, "4567", 1, None)), "{how}");
            assert!(b.takes("a", x, part(0, "0123", 1, Some(4))), "{how}");
            assert!(b.takes("a", x, part(4, "4567", 1, None)), "{how}");
            assert_eq!((b.bytes("a"), b.missing()), (bytes("01234567"), vec![]), "{how}");
        }
    }

    #[test]
    fn with_its_first_piece_a_map_has_the_keys_of_the_piece_and_no_others() {
        let mut b = Bench::new();
        let old = [("a", Some("old")), ("c", Some("old")), ("e", Some("old")), ("g", Some("old"))];
        b.run("m", Action::Batch, Some(batch(&old)));
        let x = b.run("m", Action::Batch, None);
        assert!(b.takes("m", x, some("", 2, &[("b", 2, "2"), ("c", 1, "old")], Some("f"))));
        let held = |b: &Bench| b.group().held[&b.group().name(map("m"))].clone();
        assert_eq!(held(&b), (v(2), Data::Map(keys(&[("b", 2, "2"), ("c", 1, "old")]))));
        assert_eq!(b.missing(), [map("m")]);
        assert!(!b.takes("m", x, some("d", 2, &[("f", 2, "6")], None)));
        assert!(b.takes("m", x, some("f", 2, &[("f", 2, "6")], None)));
        let all = whole(Content::Map(Some((v(2), keys(&[("b", 2, "2"), ("c", 1, "old"), ("f", 2, "6")])))));
        assert_eq!(b.ask(fetch(map("m"))), Answer::Fetched(Ok((2, all))));
    }

    #[test]
    fn a_batch_leaves_a_map_filled_as_far_as_it_was() {
        let mut b = Bench::new();
        let x = b.run("m", Action::Batch, None);
        assert!(b.takes("m", x, some("", 1, &[("b", 1, "2"), ("c", 1, "3")], Some("f"))));
        b.events();
        // 4.3: its keys are set and deleted where the map is filled and where
        // it is not, and the pieces that follow are as of it
        let y = b.run("m", Action::Batch, Some(batch(&[("a", Some("A")), ("c", None), ("h", Some("H"))])));
        assert_eq!((b.told(), b.missing()), (vec![], vec![map("m")]));
        assert!(!b.takes("m", x, some("f", 1, &[("f", 1, "6")], None)));
        assert!(b.takes("m", y, some("f", 2, &[("f", 1, "6"), ("h", 2, "H")], None)));
        let all = keys(&[("a", 2, "A"), ("b", 1, "2"), ("f", 1, "6"), ("h", 2, "H")]);
        assert_eq!(b.ask(fetch(map("m"))), Answer::Fetched(Ok((2, whole(Content::Map(Some((v(2), all))))))));
    }

    #[test]
    #[should_panic(expected = "is ahead")]
    fn nothing_is_installed_ahead_of_the_log() {
        let mut b = Bench::new();
        b.run("a", Action::Put, None);
        b.append("a", Action::Write { at: 0 }, Some(bytes("2")));
        b.install("a", 2, Content::Blob(Some((v(2), bytes("two")))));
    }

    #[test]
    fn what_differs_is_missing_as_of_what_the_replica_has_applied() {
        let mut b = Bench::new();
        b.put("a", "mine");
        b.put("b", "b");
        b.ask(Request::Differs { object: blob("a") });
        assert_eq!((b.events(), b.read("a")), (vec![Event::Whole(G, blob("a"), false)], Err(Missing)));
        assert!(!b.install("a", 1, Content::Blob(Some((v(1), bytes("theirs"))))));
        assert!(b.install("a", 2, Content::Blob(Some((v(1), bytes("theirs"))))));
        assert_eq!(b.read("a"), has("theirs", 1));
    }

    fn cursor(b: &mut Bench) -> Option<NameHash> {
        match b.ask(Request::Load) {
            Answer::Loaded(loaded) => loaded.cursor,
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_log_that_begins_again_leaves_what_the_replica_holds_unscanned() {
        let mut b = Bench::new();
        for name in ["a", "b", "c", "d"] {
            b.put(name, "old");
        }
        b.run("m", Action::Batch, Some(batch(&[("k", Some("old"))])));
        b.run("lost", Action::Put, None);
        b.events();

        b.ask(Request::Restart { base: 10, epoch: Epoch(1) });
        let loaded = Loaded { base: 10, base_epoch: Epoch(1), end: 10, applied: 10, cursor: Some(NameHash(0)) };
        assert_eq!(b.ask(Request::Load), Answer::Loaded(loaded));
        assert_eq!(b.ask(Request::ReadLog { after: 10, upto: 10, payloads: true }), Answer::Log(vec![]));

        // All of it is missing, and what was listed before is listed still
        assert_eq!((b.read("a"), b.read("none"), b.missing()), (Err(Missing), Err(Missing), vec![blob("lost")]));
        assert_eq!(b.ask(fetch(blob("a"))), Answer::Fetched(Err(Missing)));
        assert_eq!(b.events(), []);

        // A whole put and a delete are applied; a part is not, and lists its object
        b.put("a", "new");
        b.run("b", Action::Write { at: 0 }, Some(bytes("new")));
        b.run("c", DELETE, None);
        b.run("m", Action::Batch, Some(batch(&[("k2", Some("new"))])));
        assert_eq!(b.told(), [Event::Whole(G, blob("b"), false), Event::Whole(G, map("m"), false)]);
        let held = |b: &Bench, object: ObjectId| b.group().held.get(&b.group().name(object)).cloned();
        assert_eq!(held(&b, blob("a")), Some((v(11), Data::Blob(bytes("new"), 1))));
        assert_eq!(held(&b, blob("b")), Some((v(2), Data::Blob(bytes("old"), 1))));
        assert_eq!(held(&b, blob("c")), None);
        assert_eq!(held(&b, map("m")), Some((v(14), Data::Map(keys(&[("k", 5, "old"), ("k2", 14, "new")])))));

        // Nothing is installed that is not listed, nor from a source that has
        // not applied what this log begins after (G12)
        assert!(!b.install("d", 14, Content::Blob(Some((v(4), bytes("theirs"))))));
        assert!(!b.install("lost", 9, Content::Blob(Some((v(6), bytes("theirs"))))));
        assert!(b.install("lost", 10, Content::Blob(Some((v(6), bytes("theirs"))))));
        b.ask(Request::Differs { object: blob("d") });
        assert!(!b.install("d", 13, Content::Blob(Some((v(4), bytes("theirs"))))));
        assert!(b.install("d", 14, Content::Blob(Some((v(4), bytes("theirs"))))));
        assert_eq!(b.read("d"), Err(Missing));

        // What the cursor has passed is whole, unless it is listed
        let mut names = [blob("a"), blob("b"), blob("d"), blob("lost"), map("m")].map(|object| b.group().name(object));
        names.sort();
        let whole = |b: &mut Bench| {
            names.clone().map(|(_, object)| b.ask(Request::Stat { object }) != Answer::Stat(Err(Missing)))
        };
        let listed = names.clone().map(|(_, object)| [blob("b"), map("m")].contains(&object));
        assert_eq!(whole(&mut b), [false; 5]);
        for (passed, (hash, _)) in names.iter().enumerate() {
            b.ask(Request::Scanned { upto: Some(*hash) });
            assert_eq!(cursor(&mut b), Some(*hash));
            assert_eq!(whole(&mut b), core::array::from_fn(|at| at < passed && !listed[at]));
        }
        b.ask(Request::Scanned { upto: None });
        assert_eq!(cursor(&mut b), None);
        assert_eq!(whole(&mut b), listed.map(|listed| !listed));
        assert_eq!((b.read("a"), b.read("d"), b.read("lost")), (has("new", 11), has("theirs", 4), has("theirs", 6)));
        assert_eq!(b.read("none"), Ok(None));
    }

    #[test]
    fn a_page_of_names_ends_where_a_hash_does() {
        let names = || [1, 2, 2, 2, 3].into_iter().enumerate().map(|(at, hash)| ((NameHash(hash), blob("")), at));
        let ats = |limit| {
            let (page, next) = page(names(), limit);
            (page.into_iter().map(|(_, at)| at).collect::<Vec<_>>(), next.map(|next| next.0))
        };
        assert_eq!(ats(1), (vec![0], Some(2)));
        assert_eq!(ats(2), (vec![0, 1, 2, 3], Some(3)));
        assert_eq!(ats(4), (vec![0, 1, 2, 3], Some(3)));
        assert_eq!(ats(5), (vec![0, 1, 2, 3, 4], None));
    }

    #[test]
    fn a_scan_goes_on_where_the_page_before_it_ended() {
        let mut b = Bench::new();
        let mut names: Vec<Name> = (0..20).map(|at| b.group().name(blob(&at.to_string()))).collect();
        names.sort();
        for (hash, object) in &names {
            let whole = hash.0 % 3 != 0;
            b.run(core::str::from_utf8(&object.name.0).unwrap(), Action::Put, whole.then(|| bytes("x")));
        }
        let version = |object: &ObjectId| {
            let (version, _) = b.group().held.get(&b.group().name(object.clone()))?;
            Some(*version)
        };
        let all: Vec<_> = names.iter().map(|(_, object)| (object.clone(), version(object).ok_or(Missing))).collect();
        let lost = all.iter().filter(|(_, version)| version.is_err());
        let lost: Vec<_> = lost.map(|(object, _)| object.clone()).collect();
        assert!(!lost.is_empty() && lost.len() < all.len());
        b.append("more", Action::Put, Some(bytes("x")));

        for limit in [1, 3, 20] {
            let (mut scanned, mut missing) = (Vec::new(), Vec::new());
            let (mut from, mut pages) = (Some(NameHash(0)), 0);
            while let Some(hash) = from {
                let scan = b.ask(Request::Scan { from: hash, limit });
                let Answer::Scan { as_of: 20, objects, next } = scan else { panic!("{scan:?}") };
                assert!(objects.len() == limit as usize || next.is_none());
                scanned.extend(objects);
                (from, pages) = (next, pages + 1);
            }
            assert_eq!((scanned, pages), (all.clone(), 20_u32.div_ceil(limit)));

            let mut from = Some(NameHash(0));
            while let Some(hash) = from {
                let listed = b.ask(Request::Missing { from: hash, limit });
                let Answer::Missing(names, next) = listed else { panic!("{listed:?}") };
                assert!(names.len() == limit as usize || next.is_none());
                missing.extend(names);
                from = next;
            }
            assert_eq!(missing, lost);
        }
    }

    #[test]
    fn a_flush_is_told_as_the_appends_truncations_and_restarts_it_made_durable() {
        let mut b = Bench::new();
        let record = |seq| RecordOp::Put(RecordKey::new(kind::OWN, seq, 0), vec![seq as u8]);
        let persist = |seq| Persist { seq, ops: vec![record(seq)] };
        b.append("a", Action::Put, Some(bytes("1")));
        b.append("a", Action::Put, Some(bytes("2")));
        b.ask(Request::Apply { upto: 1 });
        b.ask(Request::Truncate { end: 1 });
        b.0.persist(persist(1));
        b.append("a", Action::Put, Some(bytes("3")));
        b.0.persist(persist(2));
        assert_eq!((b.0.asked(), b.events()), (8, vec![]));

        b.0.flush(3);
        assert_eq!(b.events(), [Event::Flushed(G, 2)]);
        b.0.flush(1);
        assert_eq!(b.events(), []);
        b.0.flush(1);
        assert_eq!(b.events(), [Event::Flushed(G, 3)]);
        b.0.flush(1);
        assert_eq!(b.events(), [Event::Persisted(1)]);
        b.0.flush(2);
        assert_eq!((b.0.asked(), b.events()), (0, vec![Event::Persisted(2), Event::Flushed(G, 4)]));
        assert_eq!(b.0.records().len(), 2);

        // A crash takes what was to tell, and the count is of what the group
        // was asked for since the node started
        b.append("b", Action::Put, None);
        b.ask(Request::Differs { object: blob("b") });
        b.0.crash();
        assert_eq!((b.group().end(), b.0.records().len(), b.events()), (2, 2, vec![]));
        b.append("a", Action::Put, Some(bytes("4")));
        b.0.flush(1);
        assert_eq!(b.events(), [Event::Flushed(G, 1)]);
    }

    #[test]
    fn what_a_crash_would_leave_is_read_without_one() {
        let mut model = Model::default();
        model.request(G, Request::Create { key: KEY, copies: 1 });
        assert_eq!(model.read_durable(G, Request::Load), None);
        model.flush(1);

        let mut b = Bench(model);
        b.append("a", Action::Put, Some(bytes("1")));
        b.0.flush(1);
        b.append("a", Action::Put, Some(bytes("2")));
        let end = |answer| match answer {
            Answer::Loaded(loaded) => loaded.end,
            other => panic!("{other:?} to a load"),
        };
        assert_eq!((end(b.0.read(G, Request::Load)), b.0.read_durable(G, Request::Load).map(end)), (2, Some(1)));
        b.0.crash();
        assert_eq!(end(b.0.read(G, Request::Load)), 1);
    }

    #[test]
    fn what_tells_a_replica_that_it_is_whole_is_durable_when_it_is_answered() {
        let mut b = Bench::new();
        b.put("w", "whole");
        assert_eq!(b.0.asked(), 3);
        // An apply that leaves an object missing, or makes one whole,
        b.run("a", Action::Put, None);
        assert_eq!((b.0.asked(), b.events()), (0, vec![Event::Whole(G, blob("a"), false), Event::Flushed(G, 2)]));
        b.put("a", "mine");
        b.0.crash();
        assert_eq!((b.read("a"), b.missing()), (has("mine", 3), vec![]));
        // an install,
        let lost = b.run("a", Action::Put, None);
        assert!(b.install("a", lost, Content::Blob(Some((v(lost), bytes("theirs"))))));
        b.0.crash();
        assert_eq!(b.read("a"), has("theirs", lost));

        // and a move of the cursor
        b.ask(Request::Restart { base: 5, epoch: Epoch(1) });
        b.ask(Request::Scanned { upto: Some(NameHash(1 << 63)) });
        assert_eq!((b.0.asked(), b.events()), (0, vec![Event::Flushed(G, 1)]));
        b.put("b", "b");
        b.0.crash();
        assert_eq!((cursor(&mut b), b.group().end(), b.read("a")), (Some(NameHash(1 << 63)), 5, Err(Missing)));
        b.ask(Request::Scanned { upto: None });
        b.0.crash();
        assert_eq!((cursor(&mut b), b.read("a"), b.read("b")), (None, has("theirs", lost), Ok(None)));
    }

    #[test]
    fn a_piece_that_is_not_the_last_of_its_object_is_durable_with_what_follows_it() {
        let mut b = Bench::new();
        let lost = b.run("a", Action::Put, None);
        assert!(b.takes("a", lost, part(0, "the", lost, Some(3))));
        assert_eq!(b.0.asked(), 1);
        // What a crash takes of an object, the store is to take anew
        b.0.crash();
        assert!(!b.takes("a", lost, part(3, "irs", lost, None)));
        assert!(b.takes("a", lost, part(0, "the", lost, Some(3))));
        assert!(b.takes("a", lost, part(3, "irs", lost, None)));
        assert_eq!((b.0.asked(), b.read("a")), (0, has("theirs", lost)));
    }

    const NAMES: [&str; 8] = ["a", "b", "c", "d", "e", "f", "g", "h"];

    /// A store of @disks disks. Its replica of G keeps @copies local copies,
    /// and has a blob of each name and a map.
    fn stocked(disks: u8, copies: u8) -> Bench {
        let mut model = Model::new(disks);
        model.request(G, Request::Create { key: KEY, copies });
        let mut b = Bench(model);
        NAMES.into_iter().for_each(|name| {
            b.put(name, name);
        });
        b.run("m", Action::Batch, Some(batch(&[("k", Some("1"))])));
        b.events();
        b
    }

    /// The blobs that the store has no more.
    fn gone(b: &mut Bench) -> Vec<&'static str> {
        NAMES.into_iter().filter(|name| b.read(name) == Err(Missing)).collect()
    }

    fn copies(b: &mut Bench) -> Vec<Event> {
        b.events().into_iter().filter(|event| matches!(event, Event::Copies(..))).collect()
    }

    #[test]
    fn a_blob_in_one_local_copy_goes_with_the_disk_that_it_is_on() {
        // Each is on one disk of the three, and they are not all on one
        let took = [0, 1, 2].map(|disk| {
            let mut b = stocked(3, 1);
            b.0.fail(disk);
            gone(&mut b)
        });
        let mut all = took.concat();
        all.sort();
        assert_eq!(all, NAMES);
        assert!(took.iter().all(|took| took.len() < NAMES.len()));

        let mut b = stocked(3, 1);
        let applied = b.group().applied;
        b.0.fail(0);
        let lost: Vec<ObjectId> = took[0].iter().map(|name| blob(name)).collect();
        let mut told: Vec<ObjectId> = b.told().into_iter().map(|event| match event {
            Event::Whole(G, object, false) => object,
            other => panic!("{other:?} of a disk that died"),
        }).collect();
        told.sort();
        assert_eq!(told, lost);
        let mut listed = b.missing();
        listed.sort();
        assert_eq!(listed, lost);
        for object in lost {
            assert_eq!(b.ask(Request::Stat { object: object.clone() }), Answer::Stat(Err(Missing)));
            assert_eq!(b.ask(fetch(object)), Answer::Fetched(Err(Missing)));
        }
        // A map is no bytes on a disk
        let got = Answer::Got(Ok(Some(vec![Some((v(applied), bytes("1")))])));
        assert_eq!(b.ask(Request::Get { name: bytes("m"), keys: vec![bytes("k")] }), got);

        // What is lost is missing as of what was applied then (4.5): a part
        // of it changes nothing, and it takes an install as of there or later
        let name = took[0][0];
        let part = b.run(name, Action::Write { at: 0 }, Some(bytes("x")));
        assert_eq!((b.read(name), b.told()), (Err(Missing), vec![]));
        assert!(!b.install(name, applied, Content::Blob(Some((v(1), bytes("theirs"))))));
        assert!(b.install(name, part, Content::Blob(Some((v(part), bytes("theirs"))))));
        assert_eq!((b.read(name), b.told()), (has("theirs", part), vec![Event::Whole(G, blob(name), true)]));
        // And it is on a disk that works: the one that died held nothing of
        // it, and neither does the disk that takes its place
        b.0.replace(0);
        b.0.fail(0);
        assert!(!gone(&mut b).contains(&name));
    }

    #[test]
    fn a_blob_in_two_local_copies_outlives_a_disk_and_is_copied_again() {
        let mut b = stocked(3, 2);
        b.0.fail(0);
        assert_eq!((gone(&mut b), b.0.disks()), (vec![], 0b110));
        // With one disk left there is nowhere to keep a second copy
        b.0.fail(1);
        b.put("new", "new");
        b.0.replace(0);
        b.0.fail(2);
        assert_eq!((gone(&mut b), b.read("new"), b.0.disks()), (vec![], has("new", 10), 0b001));
    }

    #[test]
    fn a_disk_takes_what_it_held_for_good_and_nothing_that_was_asked_before() {
        let mut b = stocked(2, 1);
        b.put("late", "late");
        assert!(b.0.asked() > 0);
        b.0.fail(0);
        assert_eq!(b.0.asked(), 0);
        let (took, late) = (gone(&mut b), b.read("late"));
        assert!(!took.is_empty() && took.len() < NAMES.len());
        b.0.crash();
        assert_eq!((gone(&mut b), b.read("late")), (took, late));
        assert_eq!(b.0.now, b.0.durable);
    }

    #[test]
    #[should_panic(expected = "its last disk")]
    fn a_store_does_not_outlive_its_last_disk() {
        let mut b = stocked(2, 2);
        b.0.fail(1);
        b.0.fail(0);
    }

    #[test]
    fn a_media_error_takes_the_one_blob() {
        let mut b = stocked(1, 1);
        b.0.lose(G, bytes("c"));
        assert_eq!((gone(&mut b), b.told()), (vec!["c"], vec![Event::Whole(G, blob("c"), false)]));
        // Where there are no bytes there is nothing to lose
        b.0.lose(G, bytes("c"));
        b.0.lose(G, bytes("none"));
        assert_eq!((b.told(), b.missing()), (vec![], vec![blob("c")]));
        b.put("c", "again");
        assert_eq!(gone(&mut b), Vec::<&str>::new());
    }

    #[test]
    fn the_store_says_when_the_local_copies_are_in_place() {
        let mut b = stocked(1, 1);
        b.ask(Request::Copies { copies: 2, say: Some(Epoch(7)) });
        assert_eq!((copies(&mut b), b.0.asked()), (vec![], 0));
        b.0.replace(1);
        assert_eq!(copies(&mut b), [Event::Copies(G, Epoch(7))]);
        // What is in place when it is asked for, the store says at once
        b.ask(Request::Copies { copies: 2, say: Some(Epoch(9)) });
        assert_eq!(copies(&mut b), [Event::Copies(G, Epoch(9))]);
        // It is so for good when the store says it, and it says it once
        b.0.crash();
        b.0.fail(0);
        b.0.replace(0);
        assert_eq!((gone(&mut b), copies(&mut b)), (vec![], vec![]));

        // Of what it is not asked to say, it says nothing
        b.ask(Request::Copies { copies: 1, say: None });
        assert_eq!(copies(&mut b), []);
        b.0.fail(0);
        b.0.replace(0);
        let took = gone(&mut b);
        b.0.fail(1);
        assert_eq!(gone(&mut b).len(), NAMES.len());
        assert!(took.len() < NAMES.len());
    }

    const H: GroupId = GroupId { pool: PoolId(1), index: 1 };

    enum Op {
        Ask(GroupId, Request),
        Persist(Persist),
        Fail(u8),
        Replace(u8),
        Lose(GroupId, Bytes),
    }

    fn act(model: &mut Model, op: &Op) {
        match op {
            Op::Ask(group, request) => {
                model.request(*group, request.clone());
            }
            Op::Persist(persist) => model.persist(persist.clone()),
            Op::Fail(disk) => model.fail(*disk),
            Op::Replace(disk) => model.replace(*disk),
            Op::Lose(group, name) => model.lose(*group, name.clone()),
        }
    }

    fn written(r: &mut Rng, epoch: u64) -> (Entry, Option<Bytes>) {
        let data = |r: &mut Rng| Bytes((0..r.below(4)).map(|_| r.below(3) as u8).collect());
        let (name, action, payload) = match r.below(10) {
            0..=2 => ("blob", Action::Put, Some(data(r))),
            3..=5 => ("blob", Action::Write { at: r.below(6) }, Some(data(r))),
            6 => ("blob", DELETE, None),
            7 | 8 => {
                let set = |r: &mut Rng| (Bytes(vec![r.below(4) as u8]), r.chance(2, 3).then(|| data(r)));
                let batch: Batch = (0..r.range(1, 3)).map(|_| set(r)).collect();
                ("map", Action::Batch, Some(Bytes(wire::encode(&batch, wire::VERSION))))
            }
            _ => ("map", Action::Delete { kind: Kind::Map }, None),
        };
        let name = format!("{name}{}", r.below(4));
        (entry(epoch, &name, action), payload)
    }

    /// Something that the contract allows to ask of @model as it is.
    fn allowed(model: &Model, r: &mut Rng, persists: &mut u64) -> Op {
        if r.chance(1, 8) {
            *persists += 1;
            let key = RecordKey::new(kind::OWN, r.below(3), 0);
            let op = if r.chance(1, 4) { RecordOp::Delete(key) } else { RecordOp::Put(key, vec![r.below(256) as u8]) };
            return Op::Persist(Persist { seq: *persists, ops: vec![op] });
        }
        let id = if r.chance(1, 5) { H } else { G };
        let Some(group) = model.now.groups.get(&id) else {
            return Op::Ask(id, Request::Create { key: KEY, copies: r.range(1, 2) as u8 });
        };
        if r.chance(1, 12) {
            let disk = r.below(3) as u8;
            return match (model.disks() & (1 << disk) != 0, r.chance(1, 2)) {
                (true, true) if model.disks().count_ones() > 1 => Op::Fail(disk),
                (false, _) => Op::Replace(disk),
                _ => Op::Lose(id, written(r, 1).0.name),
            };
        }
        let request = match r.below(15) {
            0..=3 => {
                let (entry, payload) = written(r, 1);
                let payload = payload.filter(|_| r.chance(3, 4)).map_or(Payload::Absent, Payload::Inline);
                Request::Append { entries: vec![(entry, payload)] }
            }
            4..=6 => Request::Apply { upto: r.range(group.applied, group.end()) },
            7 => Request::Truncate { end: r.range(group.applied, group.end()) },
            8 => Request::Trim { upto: r.range(group.base, group.applied) },
            9 => Request::Differs { object: written(r, 1).0.object() },
            10 | 11 => {
                let (as_of, object) = (r.range(group.base, group.applied), written(r, 1).0.object());
                let nine = Bytes(vec![9]);
                // Where the replica has the object filled, at the version
                // that it has there, or from the start, at a version that
                // the object may have had when the log last passed it
                let name = group.name(object.clone());
                let lack = group.missing.get(&name);
                let seq = r.range(0, lack.map_or(as_of, |lack| lack.x.min(as_of)));
                let fill = lack.and_then(|lack| lack.fill.clone());
                let fill = fill.filter(|_| r.chance(1, 2)).map(|fill| (fill, group.held[&name].0));
                let first = (Place::start(object.kind), Version { epoch: Epoch(1), seq });
                let (none, last) = (fill.is_none() && r.chance(1, 4), r.chance(1, 2));
                let (from, version) = fill.unwrap_or(first);
                let (content, next) = match &from {
                    Place::Byte(_) if none => (Content::Blob(None), None),
                    Place::Key(_) if none => (Content::Map(None), None),
                    Place::Byte(at) => (Content::Blob(Some((version, nine))), (!last).then(|| Place::Byte(at + 1))),
                    Place::Key(Bytes(key)) => {
                        let (key, next) = (Bytes([&key[..], &[9]].concat()), Bytes([&key[..], &[9, 0]].concat()));
                        let keys = Keys::from([(key, (version, nine))]);
                        (Content::Map(Some((version, keys))), (!last).then_some(Place::Key(next)))
                    }
                };
                Request::Install { name: object.name, as_of, piece: Piece { from, content, next } }
            }
            12 => match group.cursor {
                Some(NameHash(cursor)) => {
                    Request::Scanned { upto: r.chance(2, 3).then(|| NameHash(r.range(cursor, u64::MAX))) }
                }
                None => Request::Restart { base: group.end() + r.below(3), epoch: Epoch(1) },
            },
            13 => Request::Copies { copies: r.range(1, 3) as u8, say: (r.below(2) == 0).then(|| Epoch(r.below(4))) },
            _ if id == H => Request::Drop,
            _ => Request::Restart { base: group.end() + r.below(3), epoch: Epoch(1) },
        };
        Op::Ask(id, request)
    }

    #[test]
    fn a_crash_keeps_what_was_durable_and_of_the_rest_what_was_asked_first() {
        let (mut crashed_with, mut kept) = (0, 0);
        for seed in 0..500 {
            let mut r = Rng::new(seed);
            let (mut model, mut ops, mut persists) = (Model::new(3), Vec::new(), 0);
            let (mut persisted, mut flushed) = (None, None);
            for _ in 0..r.range(1, 80) {
                let op = allowed(&model, &mut r, &mut persists);
                act(&mut model, &op);
                ops.push(op);
                if r.chance(1, 6) {
                    model.flush(r.range(0, model.asked() as u64) as usize);
                }
                for event in model.events() {
                    match event {
                        Event::Persisted(seq) => persisted = Some(seq),
                        Event::Flushed(G, counted) => flushed = Some(counted),
                        Event::Flushed(..) | Event::Whole(..) | Event::Copies(..) => {}
                    }
                }
            }
            let durable = ops.len() - model.asked();
            crashed_with += model.asked();
            kept += durable;
            model.crash();

            let mut prefix = Model::new(3);
            ops[..durable].iter().for_each(|op| act(&mut prefix, op));
            prefix.flush(prefix.asked());
            assert_eq!(model.now, prefix.now, "seed {seed}");
            assert_eq!(model.now, model.durable, "seed {seed}");

            // What was told is of that prefix, and all that was to tell of it
            let mut last = ops[..durable].iter().filter_map(|op| match op {
                Op::Persist(persist) => Some(persist.seq),
                _ => None,
            });
            let counted = ops[..durable].iter().filter(|op| {
                matches!(op, Op::Ask(G, Request::Append { .. } | Request::Truncate { .. } | Request::Restart { .. }))
            });
            assert_eq!((persisted, flushed.unwrap_or(0)), (last.next_back(), counted.count() as u64), "seed {seed}");
        }
        assert!(crashed_with > 1000 && kept > 1000, "{crashed_with} lost, {kept} kept");
    }

    /// The source applies every write as it gets it, and trims its log. The
    /// learner gets the entries late, and some without their bytes; it
    /// fetches what its missing set lists, and when its log has fallen behind
    /// the source's it is filled by scanning, noting what differs. Fetched
    /// objects arrive in pieces: late, in any order, and some twice. They
    /// wait, as the pages of the scan do, until the learner's log is where the
    /// source's was (G5, G12). The learner crashes, and goes on from what was
    /// durable.
    #[test]
    fn a_replica_that_fetches_what_it_misses_ends_as_its_source() {
        fn receive(source: &Bench, learner: &mut Bench, entries: &[(Entry, Option<Bytes>)], r: &mut Rng) -> bool {
            let (theirs, mine) = (source.group(), learner.group().end());
            if mine < theirs.base {
                learner.ask(Request::Restart { base: theirs.base, epoch: theirs.base_epoch });
                return true;
            }
            if mine < theirs.end() {
                let (entry, payload) = entries[mine as usize].clone();
                let payload = payload.filter(|_| r.chance(1, 2)).map_or(Payload::Absent, Payload::Inline);
                learner.ask(Request::Append { entries: vec![(entry, payload)] });
            }
            false
        }

        /// The piece of @object that the learner is to have next, as the
        /// source has it: a few bytes of it.
        fn part(source: &mut Bench, learner: &Bench, object: ObjectId, r: &mut Rng) -> (Bytes, u64, Piece) {
            let fill = learner.group().missing[&learner.group().name(object.clone())].fill.clone();
            let from = fill.unwrap_or(Place::start(object.kind));
            match source.ask(Request::Fetch { object: object.clone(), from, limit: r.range(1, 3) as u32 }) {
                Answer::Fetched(Ok((as_of, piece))) => (object.name, as_of, piece),
                other => panic!("{other:?} from a source that is whole"),
            }
        }

        /// All of @object as @of holds it, if it is whole there, and how
        /// far that has applied its log.
        fn held(of: &mut Bench, object: &ObjectId) -> Option<(u64, Content)> {
            match of.ask(fetch(object.clone())) {
                Answer::Fetched(Ok((as_of, piece))) => Some((as_of, piece.content)),
                _ => None,
            }
        }

        /// What @content has below @fill.
        fn below(content: &Content, fill: &Place) -> Data {
            match (content, fill) {
                (Content::Blob(Some((_, Bytes(data)))), Place::Byte(fill)) => {
                    Data::Blob(Bytes(data[..data.len().min(*fill as usize)].to_vec()), 1)
                }
                (Content::Map(Some((_, keys))), Place::Key(fill)) => {
                    Data::Map(keys.range(..fill.clone()).map(|(key, held)| (key.clone(), held.clone())).collect())
                }
                other => panic!("{other:?} is filled"),
            }
        }

        type Scan = (NameHash, u64, Vec<(ObjectId, Result<Version, Missing>)>, Option<NameHash>);

        fn scan(of: &mut Bench, from: NameHash, limit: u32) -> Scan {
            match of.ask(Request::Scan { from, limit }) {
                Answer::Scan { as_of, objects, next } => (from, as_of, objects, next),
                other => panic!("{other:?} to a scan"),
            }
        }

        /// A step of the backfill: asks the source for the names from the
        /// cursor on, or compares those that came with what the learner has.
        fn fill(source: &mut Bench, learner: &mut Bench, scanned: &mut Option<Scan>, r: &mut Rng) -> u32 {
            let Some(cursor) = learner.group().cursor else { return 0 };
            let Some((from, as_of, theirs, next)) = scanned.take() else {
                *scanned = Some(scan(source, cursor, r.range(1, 3) as u32));
                return 0;
            };
            // Of an earlier backfill, or too old for this log (G12)
            if from != cursor || as_of < learner.group().base {
                return 0;
            }
            if as_of > learner.group().end() {
                *scanned = Some((from, as_of, theirs, next));
                return 0;
            }
            learner.ask(Request::Apply { upto: as_of.max(learner.group().applied) });
            let (_, _, mine, mine_next) = scan(learner, cursor, r.range(1, 3) as u32);
            let upto = match (next, mine_next) {
                (Some(theirs), Some(mine)) => Some(theirs.min(mine)),
                (theirs, mine) => theirs.or(mine),
            };
            let within = |objects: Vec<(ObjectId, Result<Version, Missing>)>| -> BTreeMap<_, _> {
                objects.into_iter().filter(|(object, _)| upto.is_none_or(|upto| object.hash(&KEY) < upto)).collect()
            };
            let (theirs, mine) = (within(theirs), within(mine));
            let mut differ = 0;
            for object in theirs.keys().chain(mine.keys()) {
                if theirs.get(object) != mine.get(object) {
                    learner.ask(Request::Differs { object: object.clone() });
                    differ += 1;
                }
            }
            learner.ask(Request::Scanned { upto });
            differ
        }

        let all: [ObjectId; 8] = core::array::from_fn(|at| match at % 2 {
            0 => blob(&format!("blob{}", at / 2)),
            _ => map(&format!("map{}", at / 2)),
        });
        let (mut restarts, mut differ, mut taken, mut stale, mut bare, mut crashes) = (0, 0, 0, 0, 0, 0);
        let mut filled = 0;
        for seed in 0..300 {
            let mut r = Rng::new(seed);
            let (mut source, mut learner) = (Bench::new(), Bench::new());
            learner.0.flush(1);
            let mut entries: Vec<(Entry, Option<Bytes>)> = Vec::new();
            let mut fetched: Vec<(Bytes, u64, Piece)> = Vec::new();
            let mut scanned = None;
            // Every object as the source had it after each entry
            let whole = |source: &mut Bench| all.clone().map(|object| held(source, &object).expect("a whole source").1);
            let mut history = vec![whole(&mut source)];

            for _ in 0..r.range(50, 400) {
                match r.below(10) {
                    0 | 1 => {
                        let (entry, payload) = written(&mut r, 1 + entries.len() as u64 / 16);
                        let inline = payload.clone().map_or(Payload::Absent, Payload::Inline);
                        source.ask(Request::Append { entries: vec![(entry.clone(), inline)] });
                        entries.push((entry, payload));
                        source.ask(Request::Apply { upto: entries.len() as u64 });
                        history.push(whole(&mut source));
                        if r.chance(1, 8) {
                            let upto = r.range(source.group().base, source.group().applied);
                            source.ask(Request::Trim { upto });
                        }
                    }
                    2 | 3 => {
                        if receive(&source, &mut learner, &entries, &mut r) {
                            restarts += 1;
                        }
                    }
                    4 => {
                        let upto = r.range(learner.group().applied, learner.group().end());
                        learner.ask(Request::Apply { upto });
                        if r.chance(1, 8) {
                            let upto = r.range(learner.group().base, learner.group().applied);
                            learner.ask(Request::Trim { upto });
                        }
                    }
                    5 | 6 => {
                        let listed = learner.missing();
                        if !listed.is_empty() {
                            let object = listed[r.below(listed.len() as u64) as usize].clone();
                            fetched.push(part(&mut source, &learner, object, &mut r));
                        }
                    }
                    7 => {
                        let end = learner.group().end();
                        let ready: Vec<usize> = (0..fetched.len()).filter(|at| fetched[*at].1 <= end).collect();
                        if !ready.is_empty() {
                            let at = ready[r.below(ready.len() as u64) as usize];
                            let (name, as_of, piece) = match r.chance(1, 4) {
                                true => fetched[at].clone(),
                                false => fetched.swap_remove(at),
                            };
                            learner.ask(Request::Apply { upto: as_of.max(learner.group().applied) });
                            let listed = learner.missing().iter().any(|object| object.name == name);
                            match (learner.ask(Request::Install { name, as_of, piece }), listed) {
                                (Answer::Installed(true), _) => taken += 1,
                                (_, true) => stale += 1,
                                (_, false) => bare += 1,
                            }
                        }
                    }
                    8 => {
                        learner.0.flush(r.range(0, learner.0.asked() as u64) as usize);
                        if r.chance(1, 4) {
                            learner.0.crash();
                            crashes += 1;
                        }
                    }
                    _ => differ += fill(&mut source, &mut learner, &mut scanned, &mut r),
                }

                // What is listed is missing as of the last entry that the
                // log has passed which is of it, or of a later one (4.3)
                let mine = learner.group();
                for (name, Lack { x, fill }) in &mine.missing {
                    let object = &name.1;
                    let passed = (mine.base..mine.applied).rev().find(|at| entries[*at as usize].0.object() == *object);
                    assert!(passed.is_none_or(|at| at < *x), "seed {seed}: {object:?} as of {x}, {passed:?}");
                    // and as far as it is filled, it is the object as the
                    // entries that are applied leave it
                    let Some(fill) = fill else { continue };
                    let at = all.iter().position(|of| of == object).expect("one of them");
                    let is = below(&history[mine.applied as usize][at], fill);
                    let has = match &mine.held[name].1 {
                        Data::Blob(bytes, _) => Data::Blob(bytes.clone(), 1),
                        Data::Map(keys) => below(&Content::Map(Some((v(0), keys.clone()))), fill),
                    };
                    assert_eq!(has, is, "seed {seed}: {object:?} up to {fill:?} with {} applied", mine.applied);
                    filled += 1;
                }

                // What it holds whole is the object as the entries that it
                // has applied leave it (I8)
                for (at, object) in all.iter().enumerate() {
                    if let Some((as_of, content)) = held(&mut learner, object) {
                        assert_eq!(content, history[as_of as usize][at], "seed {seed}: {object:?} as of {as_of}");
                    }
                }
            }

            // Then all of it arrives
            for round in 0.. {
                assert!(round < 10_000, "seed {seed} does not end");
                let (end, applied, cursor) = (learner.group().end(), learner.group().applied, learner.group().cursor);
                if end < source.group().end() {
                    if receive(&source, &mut learner, &entries, &mut r) {
                        restarts += 1;
                    }
                } else if applied < end {
                    learner.ask(Request::Apply { upto: end });
                } else if cursor.is_some() {
                    differ += fill(&mut source, &mut learner, &mut scanned, &mut r);
                } else if let Some(object) = learner.missing().pop() {
                    let (name, as_of, piece) = part(&mut source, &learner, object, &mut r);
                    let installed = learner.ask(Request::Install { name, as_of, piece });
                    assert_eq!(installed, Answer::Installed(true), "seed {seed}");
                } else {
                    break;
                }
            }
            let same = |source: &Bench, learner: &Bench| {
                let (theirs, mine) = (source.group(), learner.group());
                assert_eq!((&mine.held, mine.applied), (&theirs.held, theirs.applied), "seed {seed}");
                assert_eq!((&mine.missing, mine.cursor), (&BTreeMap::new(), None), "seed {seed}");
            };
            same(&source, &learner);

            // What arrives after that changes nothing
            for (name, as_of, piece) in fetched {
                let installed = learner.ask(Request::Install { name, as_of, piece });
                assert_eq!(installed, Answer::Installed(false), "seed {seed}");
            }
            same(&source, &learner);
        }
        let seen = [restarts, differ, taken, stale, bare, crashes, filled];
        assert!(seen.iter().all(|seen| *seen > 100), "{seen:?}");
    }
}
