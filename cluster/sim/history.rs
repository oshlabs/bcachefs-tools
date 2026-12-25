// SPDX-License-Identifier: GPL-2.0

//! What the clients of a run were told, held against what its groups have
//! committed (doc/cluster/verification.md, 2).
//!
//! The committed entries of a group, one after another, are what happened
//! to its objects. Against them:
//!
//! - an entry is a write that a client asked for, in the group that its
//!   object is in, and no request has two (I6);
//! - an entry is committed after it was asked for, and a write that was
//!   answered is the entry that the answer names, committed when the answer
//!   came (G6). The entries are committed in their order, so a write that
//!   was answered before another was asked is before it in the log;
//! - a write that its node did not take, or that was never sent, has no
//!   entry;
//! - the entry of a write changes nothing if the write does not find what
//!   it expects of its object as the entries before leave it, and then
//!   alone; its client is told which of the two it is (3.3);
//! - a read gives its object as it was after an entry that was committed
//!   when the answer came, and not as it was before one that was committed
//!   when the read was asked (3.4).
//!
//! A write that has no answer may have an entry or not, and so may a change
//! of part of a blob whose client was told that the blob is unfound: the
//! primary that said so may come after one that had taken it (4.6). Time is
//! counted in the events of the world, so that of two things it is known
//! which was first.

use std::collections::BTreeMap;

use bcachefs_cluster_core::client::Outcome;
use bcachefs_cluster_core::ids::{GroupId, PoolId};
use bcachefs_cluster_core::map::Pool;
use bcachefs_cluster_core::model::Model;
use bcachefs_cluster_core::object::{Action, Done, ObjectId, Op, RequestId, Version};
use bcachefs_cluster_core::store::{Answer, Entry, Payload, Request};
use bcachefs_cluster_core::wire::{self, Bytes};

/// An operation of a client: when it was asked, and what became of it when.
pub struct Asked {
    pub pool: PoolId,
    pub op:   Op,
    pub sent: u64,
    pub done: Option<(u64, Outcome)>,
}

#[derive(Default)]
pub struct History {
    pub asked: BTreeMap<RequestId, Asked>,
    /// The committed entries of each group, each with when it was seen to
    /// be committed.
    pub logs:  BTreeMap<GroupId, Vec<(Entry, u64)>>,
}

#[derive(Default, Debug, PartialEq, Eq)]
pub struct Checked {
    /// The writes that were answered, of those the ones that were refused,
    pub writes:  usize,
    pub refused: usize,
    /// and the reads that were.
    pub reads:   usize,
}

/// What a write is in the log, and the bytes that it brings.
pub(crate) fn write(op: &Op) -> Option<(&Bytes, Action, Option<Bytes>)> {
    match op {
        Op::Put { name, data, .. } => Some((name, Action::Put, Some(data.clone()))),
        Op::Write { name, at, data, .. } => Some((name, Action::Write { at: *at }, Some(data.clone()))),
        Op::Delete { object, .. } => Some((&object.name, Action::Delete { kind: object.kind }, None)),
        Op::Batch { name, batch, .. } => Some((name, Action::Batch, Some(Bytes(wire::encode(batch, wire::VERSION))))),
        Op::Read { .. } | Op::Stat { .. } | Op::Get { .. } | Op::Scan { .. } => None,
    }
}

/// The bytes that @entry has, the entry of a write that asked for @op: none
/// if the write was refused.
pub(crate) fn bytes(op: &Op, entry: &Entry) -> Option<Bytes> {
    let refused = matches!(entry.action, Action::Refused { .. });
    write(op).and_then(|(.., bytes)| bytes).filter(|_| !refused)
}

/// @store, which has applied the entries before @seq, takes @entry with the
/// bytes that its request brought, and applies it.
pub(crate) fn apply(asked: &BTreeMap<RequestId, Asked>, store: &mut Model, group: GroupId, seq: u64, entry: &Entry) {
    let asked = asked.get(&entry.request).unwrap_or_else(|| panic!("nobody asked for {entry:?}"));
    let payload = bytes(&asked.op, entry).map_or(Payload::Absent, Payload::Inline);
    store.request(group, Request::Append { entries: vec![(entry.clone(), payload)] });
    store.request(group, Request::Apply { upto: seq });
}

/// 3.3: whether the write @op finds what it expects in @store, which has
/// applied the entries before its own.
fn finds(store: &Model, group: GroupId, op: &Op) -> bool {
    let none = BTreeMap::new();
    let (expect, keys) = match op {
        Op::Put { expect, .. } | Op::Write { expect, .. } | Op::Delete { expect, .. } => (expect, &none),
        Op::Batch { expect, keys, .. } => (expect, keys),
        read => panic!("{read:?} is no write"),
    };
    let versions = Request::Versions { object: op.object(), keys: keys.keys().cloned().collect() };
    let Answer::Versions(Ok(held)) = store.read(group, versions) else {
        panic!("a store that has applied every entry has no {:?}", op.object())
    };
    let (object, of_keys) = held.map_or((None, vec![None; keys.len()]), |(version, keys)| (Some(version), keys));
    expect.is_none_or(|expect| expect.holds(object)) && keys.values().zip(of_keys).all(|(expect, is)| expect.holds(is))
}

/// What a read gives of a store that has applied the entries up to some
/// point.
fn read(store: &Model, group: GroupId, op: &Op) -> Done {
    let request = match op.clone() {
        Op::Read { name, at, len } => Request::Read { name, at, len },
        Op::Stat { object } => Request::Stat { object },
        Op::Get { name, keys } => Request::Get { name, keys },
        Op::Scan { name, from, to, limit } => Request::ScanKeys { name, from, to, limit },
        write => panic!("{write:?} is no read"),
    };
    match store.read(group, request) {
        Answer::Read(Ok(blob)) => Done::Read { blob },
        Answer::Stat(Ok(object)) => Done::Stat { object },
        Answer::Got(Ok(values)) => Done::Got { values },
        Answer::Keys(Ok(keys)) => Done::Keys { keys },
        other => panic!("a store that has applied every entry answers {other:?}"),
    }
}

/// A read that was answered: the states of its object that the answer may
/// be of, as counts of the entries on that object.
struct Read<'a> {
    id:    RequestId,
    op:    &'a Op,
    gave:  &'a Done,
    from:  usize,
    upto:  usize,
    found: bool,
}

impl History {
    fn group(&self, pool: PoolId, of: &Pool, op: &Op) -> GroupId {
        GroupId { pool, index: op.object().hash(&of.key).group(of.groups) }
    }

    /// The store of a replica that has applied all of @log and nothing
    /// else. @each is called before the first entry and after every one,
    /// with the store, and with how many entries there are by then on the
    /// object of that one.
    pub fn replay(
        &self,
        group: GroupId,
        of: &Pool,
        log: &[(Entry, u64)],
        mut each: impl FnMut(&Model, Option<(&ObjectId, usize)>),
    ) -> Model {
        let mut store = Model::default();
        store.request(group, Request::Create { key: of.key, copies: 1 });
        each(&store, None);
        let mut entries: BTreeMap<ObjectId, usize> = BTreeMap::new();
        for (seq, (entry, _)) in (1..).zip(log) {
            apply(&self.asked, &mut store, group, seq, entry);
            let object = entry.object();
            let count = entries.entry(object.clone()).or_default();
            *count += 1;
            each(&store, Some((&object, *count)));
        }
        store
    }

    pub fn check(&self, pools: &BTreeMap<PoolId, Pool>) -> Checked {
        let mut checked = Checked::default();
        let mut entry_of: BTreeMap<RequestId, u64> = BTreeMap::new();

        for (group, log) in &self.logs {
            let of = &pools[&group.pool];
            // When each entry on an object was committed
            let mut committed: BTreeMap<ObjectId, Vec<u64>> = BTreeMap::new();
            assert!(log.is_sorted_by_key(|(_, at)| *at), "entries of {group:?} that were not committed in their order");
            for (seq, (entry, at)) in (1..).zip(log) {
                let asked = self.asked.get(&entry.request).unwrap_or_else(|| panic!("nobody asked for {entry:?}"));
                let is = write(&asked.op).is_some_and(|(name, action, _)| {
                    *name == entry.name && [action, Action::Refused { kind: action.kind() }].contains(&entry.action)
                });
                assert!(is, "{entry:?} is not what {:?} asks for", asked.op);
                let own = self.group(asked.pool, of, &asked.op);
                assert_eq!(own, *group, "{entry:?} is in a group that is not its own");
                assert!(asked.sent <= *at, "{entry:?} was committed at {at}, and asked for at {}", asked.sent);
                if let Some(twice) = entry_of.insert(entry.request, seq) {
                    panic!("I6: {:?} is the entry {twice} of {group:?}, and the entry {seq}", entry.request);
                }

                match &asked.done {
                    Some((told, Outcome::Done(done @ (Done::Written { .. } | Done::Refused)))) => {
                        let is = match entry.action {
                            Action::Refused { .. } => Done::Refused,
                            _ => Done::Written { version: Version { epoch: entry.epoch, seq } },
                        };
                        assert_eq!(*done, is, "the answer of {:?} is not what its entry says", entry.request);
                        assert!(at <= told, "G6: {:?} was answered at {told}, and committed at {at}", entry.request);
                        checked.writes += 1;
                        checked.refused += (is == Done::Refused) as usize;
                    }
                    Some((_, Outcome::GaveUp { sent: true } | Outcome::Unfound)) | None => {}
                    Some((_, other)) => panic!("{:?} has an entry, and its client was told {other:?}", entry.request),
                }
                committed.entry(entry.object()).or_default().push(*at);
            }

            let mut reads: BTreeMap<ObjectId, Vec<Read>> = BTreeMap::new();
            for (id, asked) in &self.asked {
                let Some((told, Outcome::Done(gave))) = &asked.done else { continue };
                if write(&asked.op).is_some() || self.group(asked.pool, of, &asked.op) != *group {
                    continue;
                }
                let object = asked.op.object();
                let at = committed.get(&object).map_or(&[][..], |at| &at[..]);
                let (from, upto) = (at.partition_point(|at| *at <= asked.sent), at.partition_point(|at| at <= told));
                let read = Read { id: *id, op: &asked.op, gave, from, upto, found: false };
                reads.entry(object).or_default().push(read);
            }
            let see = |store: &Model, reads: &mut Vec<Read>, count: usize| {
                for read in reads.iter_mut().filter(|read| read.from <= count && count <= read.upto) {
                    read.found |= *read.gave == self::read(store, *group, read.op);
                }
            };
            let mut next = log.iter();
            self.replay(*group, of, log, |store, entry| {
                match entry {
                    None => reads.values_mut().for_each(|reads| see(store, reads, 0)),
                    Some((object, count)) => {
                        reads.get_mut(object).into_iter().for_each(|reads| see(store, reads, count));
                    }
                }
                if let Some((entry, _)) = next.next() {
                    let op = &self.asked[&entry.request].op;
                    let (finds, refused) = (finds(store, *group, op), matches!(entry.action, Action::Refused { .. }));
                    assert!(finds != refused, "3.3: {op:?} finds what it expects: {finds}, and its entry is {entry:?}");
                }
            });
            for read in reads.values().flatten() {
                let Read { id, op, gave, from, upto, found } = read;
                assert!(found, "3.4: {id:?}, {op:?}, gave {gave:?}: not so after any of the entries {from} to {upto}");
                checked.reads += 1;
            }
        }

        for (id, asked) in &self.asked {
            if let (Some(_), Some((_, Outcome::Done(done)))) = (write(&asked.op), &asked.done) {
                assert!(matches!(done, Done::Written { .. } | Done::Refused), "{id:?}, a write, was answered {done:?}");
                assert!(entry_of.contains_key(id), "{id:?} was answered {done:?}, and has no entry");
            }
        }
        checked
    }
}

#[cfg(test)]
mod tests {
    use bcachefs_cluster_core::ids::Epoch;
    use bcachefs_cluster_core::map::{Apart, Policy};
    use bcachefs_cluster_core::object::{Expect, HashKey, Kind};

    use super::*;

    const POOL: PoolId = PoolId(1);
    const GROUP: GroupId = GroupId { pool: POOL, index: 0 };

    fn pools() -> BTreeMap<PoolId, Pool> {
        let policy = Policy { copies: 1, min: 1, apart: Apart::Host };
        BTreeMap::from([(POOL, Pool { name: "pool".into(), groups: 1, key: HashKey([3; 16]), policy })])
    }

    fn bytes(s: &str) -> Bytes {
        Bytes(s.as_bytes().to_vec())
    }

    fn rid(number: u64) -> RequestId {
        RequestId { client: 7, number }
    }

    fn version(seq: u64) -> Version {
        Version { epoch: Epoch(4), seq }
    }

    fn written(seq: u64) -> Outcome {
        Outcome::Done(Done::Written { version: version(seq) })
    }

    fn got(data: &str, seq: u64) -> Outcome {
        Outcome::Done(Done::Read { blob: Some((bytes(data), data.len() as u64, version(seq))) })
    }

    fn put(data: &str) -> Op {
        Op::Put { name: bytes("a"), data: bytes(data), expect: None }
    }

    /// A put of "new" that expects this of the blob.
    fn expects(expect: Expect) -> Op {
        Op::Put { name: bytes("a"), data: bytes("new"), expect: Some(expect) }
    }

    /// A batch on the map "m" that expects this of its keys.
    fn batch(pairs: &[(&str, &str)], keys: &[(&str, Expect)]) -> Op {
        Op::Batch {
            name:   bytes("m"),
            batch:  pairs.iter().map(|(key, value)| (bytes(key), Some(bytes(value)))).collect(),
            expect: None,
            keys:   keys.iter().map(|(key, expect)| (bytes(key), *expect)).collect(),
        }
    }

    fn get() -> Op {
        Op::Read { name: bytes("a"), at: 0, len: 9 }
    }

    #[derive(Default)]
    struct Bench {
        h: History,
    }

    impl Bench {
        /// Request @number: asked at @sent, with its outcome at @done.
        fn asks(&mut self, number: u64, op: Op, sent: u64, done: Option<(u64, Outcome)>) {
            self.h.asked.insert(rid(number), Asked { pool: POOL, op, sent, done });
        }

        /// ... and its entry is the next of the log, committed at @at.
        fn commits(&mut self, number: u64, at: u64) {
            let (name, action, _) = write(&self.h.asked[&rid(number)].op).expect("a write");
            let entry = Entry { epoch: Epoch(4), request: rid(number), name: name.clone(), action };
            self.h.logs.entry(GROUP).or_default().push((entry, at));
        }

        /// ... or the entry of a write that was refused.
        fn refuses(&mut self, number: u64, at: u64) {
            self.commits(number, at);
            let (entry, _) = self.h.logs.get_mut(&GROUP).unwrap().last_mut().unwrap();
            entry.action = Action::Refused { kind: entry.action.kind() };
        }

        fn check(&self) -> Checked {
            self.h.check(&pools())
        }
    }

    /// Two puts, of "one" and then "two", each asked, committed and
    /// answered before the next thing happens: at 10, 20 and 30, and at 40,
    /// 50 and 60.
    fn two() -> Bench {
        let mut b = Bench::default();
        b.asks(1, put("one"), 10, Some((30, written(1))));
        b.commits(1, 20);
        b.asks(2, put("two"), 40, Some((60, written(2))));
        b.commits(2, 50);
        b
    }

    #[test]
    fn a_history_that_the_logs_explain_holds() {
        let mut b = two();
        // Reads before, between and after, and reads that overlap a write
        // and see it or do not
        b.asks(3, get(), 1, Some((5, Outcome::Done(Done::Read { blob: None }))));
        b.asks(4, get(), 31, Some((35, got("one", 1))));
        b.asks(5, get(), 61, Some((65, got("two", 2))));
        b.asks(6, get(), 45, Some((55, got("one", 1))));
        b.asks(7, get(), 45, Some((55, got("two", 2))));
        // A stat, and operations that nobody answered or that were refused
        let stat = Op::Stat { object: ObjectId { kind: Kind::Blob, name: bytes("a") } };
        b.asks(8, stat, 61, Some((62, Outcome::Done(Done::Stat { object: Some((version(2), 3)) }))));
        b.asks(9, put("lost"), 61, None);
        b.asks(10, put("large"), 61, Some((62, Outcome::TooLarge)));
        b.asks(11, get(), 61, Some((70, Outcome::GaveUp { sent: true })));
        assert_eq!(b.check(), Checked { writes: 2, refused: 0, reads: 6 });

        // A write that its client gave up may have its entry all the same,
        // and so may one of a blob that was unfound
        b.asks(12, put("three"), 61, Some((70, Outcome::GaveUp { sent: true })));
        b.commits(12, 80);
        let part = Op::Write { name: bytes("a"), at: 0, data: bytes("T"), expect: None };
        b.asks(15, part, 61, Some((70, Outcome::Unfound)));
        b.commits(15, 80);
        b.asks(13, put("four"), 61, None);
        b.commits(13, 81);
        b.asks(14, get(), 90, Some((95, got("four", 5))));
        b.asks(16, get(), 90, Some((95, Outcome::Unfound)));
        assert_eq!(b.check(), Checked { writes: 2, refused: 0, reads: 7 });
    }

    #[test]
    fn a_history_of_writes_that_find_what_they_expect_or_change_nothing_holds() {
        let refused = Outcome::Done(Done::Refused);
        let mut b = two();
        b.asks(3, expects(Expect::Absent), 61, Some((63, refused.clone())));
        b.refuses(3, 62);
        b.asks(4, expects(Expect::At { version: version(1) }), 64, Some((66, refused.clone())));
        b.refuses(4, 65);
        b.asks(5, expects(Expect::At { version: version(2) }), 67, Some((69, written(5))));
        b.commits(5, 68);
        b.asks(6, get(), 70, Some((71, got("new", 5))));
        // A batch, and what it expects of keys that it sets or leaves
        b.asks(7, batch(&[("k", "1")], &[("k", Expect::Absent)]), 72, Some((74, written(6))));
        b.commits(7, 73);
        let keys = [("k", Expect::At { version: version(6) }), ("l", Expect::Present)];
        b.asks(8, batch(&[("l", "2")], &keys), 75, Some((77, refused)));
        b.refuses(8, 76);
        b.asks(9, batch(&[("l", "2")], &keys[..1]), 78, Some((80, written(8))));
        b.commits(9, 79);
        // One that nobody answered has its entry all the same
        b.asks(10, expects(Expect::Absent), 81, None);
        b.refuses(10, 82);
        assert_eq!(b.check(), Checked { writes: 8, refused: 3, reads: 1 });
    }

    #[test]
    #[should_panic(expected = "3.3")]
    fn a_write_that_finds_what_it_expects_is_not_refused() {
        let mut b = two();
        b.asks(3, expects(Expect::At { version: version(2) }), 61, None);
        b.refuses(3, 62);
        b.check();
    }

    #[test]
    #[should_panic(expected = "3.3")]
    fn a_write_that_does_not_find_what_it_expects_changes_nothing() {
        let mut b = two();
        b.asks(3, expects(Expect::At { version: version(1) }), 61, None);
        b.commits(3, 62);
        b.check();
    }

    #[test]
    #[should_panic(expected = "3.3")]
    fn a_batch_that_does_not_find_a_key_as_it_expects_changes_nothing() {
        let mut b = Bench::default();
        b.asks(1, batch(&[("k", "1")], &[]), 10, None);
        b.commits(1, 20);
        b.asks(2, batch(&[("l", "2")], &[("k", Expect::Present), ("l", Expect::Present)]), 30, None);
        b.commits(2, 40);
        b.check();
    }

    #[test]
    #[should_panic(expected = "not what its entry says")]
    fn a_write_that_was_refused_is_answered_so() {
        let mut b = two();
        b.asks(3, expects(Expect::Absent), 61, Some((63, written(3))));
        b.refuses(3, 62);
        b.check();
    }

    #[test]
    #[should_panic(expected = "not what its entry says")]
    fn a_write_that_was_carried_out_is_answered_so() {
        let mut b = two();
        b.asks(3, expects(Expect::Present), 61, Some((63, Outcome::Done(Done::Refused))));
        b.commits(3, 62);
        b.check();
    }

    #[test]
    #[should_panic(expected = "is not what")]
    fn the_entry_of_a_write_that_was_refused_is_on_its_object() {
        let mut b = two();
        b.asks(3, expects(Expect::Absent), 61, None);
        b.refuses(3, 62);
        b.h.logs.get_mut(&GROUP).unwrap()[2].0.action = Action::Refused { kind: Kind::Map };
        b.check();
    }

    #[test]
    #[should_panic(expected = "nobody asked")]
    fn an_entry_is_a_write_that_a_client_asked_for() {
        let mut b = two();
        b.h.asked.remove(&rid(2));
        b.check();
    }

    #[test]
    #[should_panic(expected = "is not what")]
    fn an_entry_is_the_write_that_its_request_asks_for() {
        let mut b = two();
        b.h.logs.get_mut(&GROUP).unwrap()[1].0.action = Action::Write { at: 0 };
        b.check();
    }

    #[test]
    #[should_panic(expected = "not its own")]
    fn an_entry_is_in_the_group_of_its_object() {
        let mut b = two();
        let log = b.h.logs.remove(&GROUP).unwrap();
        b.h.logs.insert(GroupId { pool: POOL, index: 1 }, log);
        b.check();
    }

    #[test]
    #[should_panic(expected = "I6")]
    fn a_request_has_one_entry() {
        let mut b = two();
        b.commits(1, 70);
        b.check();
    }

    #[test]
    #[should_panic(expected = "asked for at")]
    fn an_entry_is_committed_after_it_was_asked_for() {
        let mut b = Bench::default();
        b.asks(1, put("one"), 10, None);
        b.commits(1, 9);
        b.check();
    }

    #[test]
    #[should_panic(expected = "not what its entry says")]
    fn a_write_is_answered_with_its_entry() {
        let mut b = two();
        b.h.asked.get_mut(&rid(2)).unwrap().done = Some((60, written(1)));
        b.check();
    }

    #[test]
    #[should_panic(expected = "G6")]
    fn a_write_is_answered_when_it_is_committed() {
        let mut b = two();
        b.h.logs.get_mut(&GROUP).unwrap()[1].1 = 61;
        b.check();
    }

    #[test]
    #[should_panic(expected = "not committed in their order")]
    fn the_entries_of_a_log_are_committed_in_their_order() {
        let mut b = two();
        b.h.logs.get_mut(&GROUP).unwrap()[0].1 = 51;
        b.check();
    }

    #[test]
    #[should_panic(expected = "was told TooLarge")]
    fn a_write_that_a_node_did_not_take_has_no_entry() {
        let mut b = two();
        b.h.asked.get_mut(&rid(2)).unwrap().done = Some((60, Outcome::TooLarge));
        b.check();
    }

    #[test]
    #[should_panic(expected = "was told GaveUp")]
    fn a_write_that_was_never_sent_has_no_entry() {
        let mut b = two();
        b.h.asked.get_mut(&rid(2)).unwrap().done = Some((60, Outcome::GaveUp { sent: false }));
        b.check();
    }

    #[test]
    #[should_panic(expected = "has no entry")]
    fn a_write_that_was_answered_has_an_entry() {
        let mut b = two();
        b.asks(3, put("three"), 61, Some((70, written(3))));
        b.check();
    }

    #[test]
    #[should_panic(expected = "a write, was answered")]
    fn a_write_is_not_answered_as_a_read() {
        let mut b = two();
        b.asks(3, put("three"), 61, Some((70, got("two", 2))));
        b.check();
    }

    #[test]
    #[should_panic(expected = "3.4")]
    fn a_read_sees_what_was_committed_when_it_was_asked() {
        let mut b = two();
        b.asks(3, get(), 50, Some((55, got("one", 1))));
        b.check();
    }

    #[test]
    #[should_panic(expected = "3.4")]
    fn a_read_sees_nothing_that_is_committed_after_its_answer() {
        let mut b = two();
        b.asks(3, get(), 45, Some((49, got("two", 2))));
        b.check();
    }

    #[test]
    #[should_panic(expected = "3.4")]
    fn a_read_gives_the_object_as_it_was() {
        let mut b = two();
        b.asks(3, get(), 61, Some((65, got("two", 1))));
        b.check();
    }

}
