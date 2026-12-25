// SPDX-License-Identifier: GPL-2.0

//! A client of the cluster (doc/cluster/protocol.md, 3.3): it holds a copy
//! of the map, finds in it the primary of the group that an object is in,
//! and sends the operation there until it has an answer.
//!
//! Every copy of an operation carries the one request id, and its group does
//! it once however many arrive (3.7). A copy may arrive long after the
//! client has given the operation up: of one that was sent and has no
//! answer, nobody knows whether it was done, or will be.

use alloc::collections::{BTreeMap, BTreeSet};
use alloc::vec::Vec;

use crate::ids::{Epoch, GroupId, NodeId, PoolId};
use crate::map::Map;
use crate::msg;
use crate::object::{Done, Error, Op, RequestId};
use crate::rand::Rng;
use crate::time::{Duration, Instant};
use crate::wire::{self, Bytes};
use crate::wire_sum;

/// What a client and a node send each other (8).
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Message {
    /// For the node's map, if that is after the one of @have.
    MapRequest { client: u64, have: Epoch },
    /// The epoch of the node's map, and the map if the client has an older
    /// one.
    Map { epoch: Epoch, map: Option<Bytes> },
    /// For the primary of the group that the object of @op is in.
    Request { id: RequestId, pool: PoolId, op: Op },
    Reply { id: RequestId, result: Result<Done, Error> },
}

wire_sum!(Message {
    MapRequest = 1 { client, have },
    Map        = 2 { epoch, map },
    Request    = 3 { id, pool, op },
    Reply      = 4 { id, result },
});

#[derive(Clone, Debug)]
pub struct Config {
    /// An operation that has no answer is tried again after this long,
    pub retry: Duration,
    /// and is given up when it has been tried so often, or when the time for
    /// that has passed: no copy of it is sent later (protocol.md, 3.7).
    pub tries: u32,
}

/// What became of an operation.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Outcome {
    Done(Done),
    /// It asks for more than the cluster takes, and nothing was done.
    TooLarge,
    /// The object is unfound: every replica of its group has told the
    /// primary that it holds none (protocol.md, 4.6). That is no verdict,
    /// and the object may be found yet. A write may have been done all the
    /// same, and may yet be, by a copy of it that finds the object whole
    /// again.
    Unfound,
    /// There was no answer. If the operation was @sent, it may have been
    /// done, and may yet be.
    GaveUp { sent: bool },
}

struct Pending {
    pool:  PoolId,
    op:    Op,
    /// The node that it was last sent to.
    to:    Option<NodeId>,
    again: Instant,
    tries: u32,
    until: Instant,
}

pub struct Client {
    cfg:     Config,
    id:      u64,
    count:   u64,
    /// Nodes to ask for a map, beside those of the map that the client has.
    seeds:   Vec<NodeId>,
    /// Which of the nodes is asked next.
    turn:    u64,
    map:     Option<Map>,
    /// When a map was asked for, while there is no answer.
    asked:   Option<Instant>,
    pending: BTreeMap<u64, Pending>,

    /// For the shell to take: what goes to the network,
    pub send: Vec<(NodeId, msg::Message)>,
    /// and what became of each operation, by the number that request() gave
    /// it.
    pub done: Vec<(u64, Outcome)>,
}

impl Client {
    /// A client that has drawn its number: every start of one is another
    /// client (3.7).
    pub fn new(cfg: Config, seed: u64, seeds: Vec<NodeId>) -> Client {
        let mut rng = Rng::new(seed);
        let (id, turn) = (rng.u64(), rng.u64());
        Client {
            cfg,
            id,
            count: 0,
            seeds,
            turn,
            map: None,
            asked: None,
            pending: BTreeMap::new(),
            send: Vec::new(),
            done: Vec::new(),
        }
    }

    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn map(&self) -> Option<&Map> {
        self.map.as_ref()
    }

    pub fn deadline(&self) -> Option<Instant> {
        self.pending.values().map(|pending| pending.again).min()
    }

    fn epoch(&self) -> Epoch {
        self.map.as_ref().map_or(Epoch(0), |map| map.epoch())
    }

    /// The primary of the group that the object of @op is in, as the map
    /// has it.
    fn primary(&self, pool: PoolId, op: &Op) -> Option<NodeId> {
        let map = self.map.as_ref()?;
        let hashed = map.pools().get(&pool)?;
        let group = GroupId { pool, index: op.object().hash(&hashed.key).group(hashed.groups) };
        map.groups().get(&group)?.primary()
    }

    fn send(&mut self, number: u64, to: NodeId) {
        let pending = self.pending.get_mut(&number).expect("an operation that waits");
        pending.to = Some(to);
        let id = RequestId { client: self.id, number };
        let request = Message::Request { id, pool: pending.pool, op: pending.op.clone() };
        self.send.push((to, msg::Message::Client(request)));
    }

    /// A node is asked for its map: @from, or of those that the client knows
    /// of the next in turn, so that none that is gone is asked twice before
    /// one that is there. Once in the time that an operation waits, unless
    /// the answer comes before.
    fn refresh(&mut self, now: Instant, from: Option<NodeId>) {
        if self.asked.is_some_and(|asked| now < asked + self.cfg.retry) {
            return;
        }
        let known = self.map.iter().flat_map(|map| map.nodes().keys().copied());
        let nodes: BTreeSet<NodeId> = self.seeds.iter().copied().chain(known).collect();
        let next = self.turn.checked_rem(nodes.len() as u64).and_then(|at| nodes.iter().nth(at as usize));
        let Some(to) = from.or(next.copied()) else { return };
        if from.is_none() {
            self.turn = self.turn.wrapping_add(1);
        }
        self.asked = Some(now);
        self.send.push((to, msg::Message::Client(Message::MapRequest { client: self.id, have: self.epoch() })));
    }

    /// The operation goes to the primary that the map has for it. If there
    /// is none, or it does not answer, the map may be an old one.
    fn attempt(&mut self, now: Instant, number: u64) {
        let pending = self.pending.get_mut(&number).expect("an operation that waits");
        if pending.tries == self.cfg.tries || now >= pending.until {
            let sent = pending.to.is_some();
            self.pending.remove(&number);
            return self.done.push((number, Outcome::GaveUp { sent }));
        }
        let first = pending.tries == 0;
        pending.tries += 1;
        pending.again = now + self.cfg.retry;
        let (pool, op) = (pending.pool, pending.op.clone());
        let primary = self.primary(pool, &op);
        if let Some(to) = primary {
            self.send(number, to);
        }
        if primary.is_none() || !first {
            self.refresh(now, None);
        }
    }

    /// An operation on an object of @pool. What becomes of it is told in
    /// done, under the number returned.
    pub fn request(&mut self, now: Instant, pool: PoolId, op: Op) -> u64 {
        self.count += 1;
        let until = now + self.cfg.retry * self.cfg.tries as u64;
        self.pending.insert(self.count, Pending { pool, op, to: None, again: now, tries: 0, until });
        self.attempt(now, self.count);
        self.count
    }

    pub fn tick(&mut self, now: Instant) {
        let due = |(number, pending): (&u64, &Pending)| (pending.again <= now).then_some(*number);
        for number in self.pending.iter().filter_map(due).collect::<Vec<u64>>() {
            self.attempt(now, number);
        }
    }

    pub fn step(&mut self, now: Instant, from: NodeId, message: Message) {
        match message {
            Message::Map { epoch, map } => {
                self.asked = None;
                let newer = |map: &Map| map.epoch() > self.epoch();
                let Some(map) = map.and_then(|map| wire::unpack::<Map>(&map.0).ok()).filter(newer) else {
                    // It had no newer one when it answered, and has one now
                    if epoch > self.epoch() {
                        self.refresh(now, Some(from));
                    }
                    return;
                };
                self.map = Some(map);
                // What waits for a node that is the primary no more goes to
                // the one that is
                let moved = |(number, pending): (&u64, &Pending)| {
                    let primary = self.primary(pending.pool, &pending.op)?;
                    (pending.to != Some(primary)).then_some((*number, primary))
                };
                for (number, primary) in self.pending.iter().filter_map(moved).collect::<Vec<_>>() {
                    self.send(number, primary);
                }
            }
            Message::Reply { id, result } => {
                if id.client != self.id || !self.pending.contains_key(&id.number) {
                    return;
                }
                let outcome = match result {
                    Ok(done) => Outcome::Done(done),
                    Err(Error::TooLarge) => Outcome::TooLarge,
                    Err(Error::Unfound) => Outcome::Unfound,
                    // The node knows of a map that this client has not
                    Err(Error::NotPrimary { epoch }) if epoch > self.epoch() => return self.refresh(now, Some(from)),
                    // The operation is tried again when its time comes: the
                    // group may serve by then, or the map have another
                    // primary
                    Err(Error::NotPrimary { .. } | Error::Busy | Error::BelowMinimum) => return,
                };
                self.pending.remove(&id.number);
                self.done.push((id.number, outcome));
            }
            Message::MapRequest { .. } | Message::Request { .. } => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use alloc::string::String;
    use core::mem;

    use super::*;
    use crate::ids::{Incarnation, Uuid};
    use crate::map::{About, Apart, Change, Kind, Policy, Settings};
    use crate::object::{HashKey, Version};

    const POOL: PoolId = PoolId(1);
    const KEY: HashKey = HashKey([5; 16]);

    fn n(id: u32) -> NodeId {
        NodeId(id)
    }

    fn ms(millis: u64) -> Duration {
        Duration::from_millis(millis)
    }

    fn bytes(s: &str) -> Bytes {
        Bytes(s.as_bytes().to_vec())
    }

    fn put(name: &str) -> Op {
        Op::Put { name: bytes(name), data: bytes("x"), expect: None }
    }

    fn change(map: &mut Map, change: Change) {
        let epoch = Epoch(map.epoch().0 + 1);
        assert_eq!(map.apply(epoch, &[change]).results, [Ok(())]);
    }

    /// Stores 1 to 3, and a pool of two groups: the first store leads the
    /// one, and the second the other.
    fn map() -> Map {
        let uuid = |id: u32| Uuid([id as u8; 16]);
        let mut map = Map::bootstrap(Uuid([9; 16]), 1, Settings::default(), uuid(1), About::default());
        for id in 2..=3 {
            change(&mut map, Change::Join { uuid: uuid(id), kind: Kind::Store, about: About::default() });
        }
        for id in 1..=3 {
            let (incarnation, primaries) = (Incarnation(1), BTreeMap::new());
            change(&mut map, Change::Register { node: n(id), incarnation, nonce: id as u64, primaries });
            change(&mut map, Change::Up { node: n(id) });
        }
        let replicas: BTreeMap<NodeId, u8> = (1..=3).map(|id| (n(id), 1)).collect();
        let groups = vec![(replicas.clone(), n(1)), (replicas, n(2))];
        let policy = Policy { copies: 3, min: 2, apart: Apart::Host };
        change(&mut map, Change::CreatePool { name: "data".into(), key: KEY, policy, groups });
        map
    }

    /// A name whose object is in group @index of the pool.
    fn name(index: u32) -> String {
        let group = |name: &String| put(name).object().hash(&KEY).group(2);
        (0..1000).map(|at| alloc::format!("object{at}")).find(|name| group(name) == index).expect("a name")
    }

    fn told(map: &Map) -> Message {
        Message::Map { epoch: map.epoch(), map: Some(Bytes(wire::pack(map))) }
    }

    struct Bench {
        now: Instant,
        c:   Client,
    }

    impl Bench {
        /// A client that tries an operation every 100 ms, three times.
        fn new(seeds: &[u32]) -> Bench {
            let cfg = Config { retry: ms(100), tries: 3 };
            Bench { now: Instant::from_nanos(1 << 30), c: Client::new(cfg, 7, seeds.iter().map(|id| n(*id)).collect()) }
        }

        /// ... and has the map.
        fn with_map() -> Bench {
            let mut b = Bench::new(&[]);
            b.step(3, told(&map()));
            b
        }

        fn step(&mut self, from: u32, message: Message) {
            self.c.step(self.now, n(from), message);
        }

        fn request(&mut self, name: &str) -> u64 {
            self.c.request(self.now, POOL, put(name))
        }

        fn reply(&mut self, from: u32, number: u64, result: Result<Done, Error>) {
            self.step(from, Message::Reply { id: self.id(number), result });
        }

        fn pass(&mut self, time: Duration) {
            self.now = self.now + time;
            self.c.tick(self.now);
        }

        fn id(&self, number: u64) -> RequestId {
            RequestId { client: self.c.id(), number }
        }

        /// What the client has sent since this was last asked.
        fn sent(&mut self) -> Vec<(u32, Message)> {
            let client = |message| match message {
                msg::Message::Client(message) => message,
                other => panic!("a client sent {other:?}"),
            };
            mem::take(&mut self.c.send).into_iter().map(|(to, message)| (to.0, client(message))).collect()
        }

        fn asks(&self, number: u64, name: &str) -> Message {
            Message::Request { id: self.id(number), pool: POOL, op: put(name) }
        }

        fn wants_map(&self) -> Message {
            Message::MapRequest { client: self.c.id(), have: self.c.epoch() }
        }
    }

    fn written(seq: u64) -> Result<Done, Error> {
        Ok(Done::Written { version: Version { epoch: Epoch(8), seq } })
    }

    #[test]
    fn an_operation_goes_to_the_primary_of_the_group_that_its_object_is_in() {
        let mut b = Bench::with_map();
        let (first, second) = (name(0), name(1));
        assert_eq!((b.request(&first), b.request(&second), b.request(&first)), (1, 2, 3));
        assert_eq!(b.sent(), [(1, b.asks(1, &first)), (2, b.asks(2, &second)), (1, b.asks(3, &first))]);
        // A pool that the map has not is nobody's
        b.c.request(b.now, PoolId(2), put(&first));
        assert_eq!(b.sent().len(), 1);
        assert_eq!(b.c.pending[&4].to, None);
    }

    #[test]
    fn a_client_without_a_map_asks_for_one_and_then_sends() {
        let mut b = Bench::new(&[3]);
        let first = name(0);
        b.request(&first);
        assert_eq!(b.sent(), [(3, Message::MapRequest { client: b.c.id(), have: Epoch(0) })]);
        b.step(3, told(&map()));
        assert_eq!((b.sent(), b.c.map()), (vec![(1, b.asks(1, &first))], Some(&map())));
    }

    #[test]
    fn a_map_is_asked_of_each_node_before_it_is_asked_of_one_again() {
        let mut b = Bench::with_map();
        b.c.cfg.tries = 4;
        // No node answers. One that is there would be found: the client has
        // asked as many as its map has nodes
        b.request(&name(0));
        b.sent();
        let mut asked = Vec::new();
        for _ in 0..3 {
            b.pass(ms(100));
            let wants = b.wants_map();
            asked.extend(b.sent().into_iter().filter(|(_, message)| *message == wants).map(|(to, _)| to));
        }
        asked.sort();
        assert_eq!(asked, [1, 2, 3]);
    }

    #[test]
    fn an_operation_without_an_answer_is_tried_again_and_given_up_in_the_end() {
        let mut b = Bench::with_map();
        let first = name(0);
        b.request(&first);
        b.sent();
        assert_eq!(b.c.deadline(), Some(b.now + ms(100)));
        b.pass(ms(99));
        assert_eq!(b.sent(), []);

        // The primary may be another by now, so somebody is asked for the
        // map too
        for _ in 0..2 {
            b.pass(ms(100));
            let sent = b.sent();
            assert_eq!((sent.len(), &sent[0], &sent[1].1), (2, &(1, b.asks(1, &first)), &b.wants_map()));
            assert!((1..=3).contains(&sent[1].0));
        }
        b.pass(ms(100));
        assert_eq!((b.sent(), &b.c.done), (vec![], &vec![(1, Outcome::GaveUp { sent: true })]));
        assert_eq!(b.c.deadline(), None);
    }

    #[test]
    fn no_copy_of_an_operation_is_sent_once_the_time_for_its_tries_has_passed() {
        let mut b = Bench::with_map();
        let first = name(0);
        // 3.7: a client that was stopped has tried once, and tries no more
        b.request(&first);
        b.sent();
        b.pass(ms(300));
        assert_eq!((b.sent(), &b.c.done), (vec![], &vec![(1, Outcome::GaveUp { sent: true })]));
        // One that wakes before that time is over tries once more
        b.request(&first);
        b.sent();
        b.pass(ms(299));
        assert_eq!(b.sent().first(), Some(&(1, b.asks(2, &first))));
        b.pass(ms(100));
        assert_eq!((b.sent(), b.c.done.last()), (vec![], Some(&(2, Outcome::GaveUp { sent: true }))));
    }

    #[test]
    fn an_operation_that_was_never_sent_is_known_not_to_be_done() {
        let mut b = Bench::new(&[]);
        b.request("a");
        b.pass(ms(100));
        b.pass(ms(100));
        assert_eq!((b.sent(), &b.c.done), (vec![], &vec![]));
        b.pass(ms(100));
        assert_eq!(b.c.done, [(1, Outcome::GaveUp { sent: false })]);
    }

    #[test]
    fn an_answer_ends_its_operation() {
        let mut b = Bench::with_map();
        let first = name(0);
        for _ in 0..4 {
            b.request(&first);
        }
        b.sent();

        b.reply(1, 2, written(5));
        b.reply(1, 3, Err(Error::TooLarge));
        b.reply(1, 4, Err(Error::Unfound));
        let wrote = Outcome::Done(written(5).expect("a write that was done"));
        let done = vec![(2, wrote), (3, Outcome::TooLarge), (4, Outcome::Unfound)];
        assert_eq!(b.c.done, done);
        // An answer that comes twice, one to nothing that was asked, and
        // one to another client
        b.reply(1, 2, written(6));
        b.reply(1, 9, written(6));
        b.step(1, Message::Reply { id: RequestId { client: b.c.id() + 1, number: 1 }, result: written(6) });
        assert_eq!(b.c.done, done);

        // What has its answer is not sent again
        b.pass(ms(100));
        assert_eq!(b.sent()[0], (1, b.asks(1, &first)));
        assert_eq!(b.sent().len(), 0);
    }

    #[test]
    fn a_node_that_knows_a_newer_map_is_asked_for_it() {
        let mut b = Bench::with_map();
        b.request(&name(0));
        b.sent();
        let epoch = b.c.epoch();

        // The node is behind, or busy: the operation waits for its time
        b.reply(1, 1, Err(Error::NotPrimary { epoch }));
        b.reply(1, 1, Err(Error::NotPrimary { epoch: Epoch(epoch.0 - 1) }));
        b.reply(1, 1, Err(Error::Busy));
        b.reply(1, 1, Err(Error::BelowMinimum));
        assert_eq!((b.sent(), &b.c.done, b.c.deadline()), (vec![], &vec![], Some(b.now + ms(100))));

        b.reply(1, 1, Err(Error::NotPrimary { epoch: Epoch(epoch.0 + 1) }));
        assert_eq!(b.sent(), [(1, b.wants_map())]);
        // ... once, until there is an answer or it is long in coming
        b.reply(1, 1, Err(Error::NotPrimary { epoch: Epoch(epoch.0 + 1) }));
        assert_eq!(b.sent(), []);
        b.step(1, Message::Map { epoch, map: None });
        b.reply(2, 1, Err(Error::NotPrimary { epoch: Epoch(epoch.0 + 1) }));
        assert_eq!(b.sent(), [(2, b.wants_map())]);
        b.now = b.now + ms(99);
        b.reply(3, 1, Err(Error::NotPrimary { epoch: Epoch(epoch.0 + 1) }));
        assert_eq!(b.sent(), []);
        b.now = b.now + ms(1);
        b.reply(3, 1, Err(Error::NotPrimary { epoch: Epoch(epoch.0 + 1) }));
        assert_eq!(b.sent(), [(3, b.wants_map())]);
    }

    #[test]
    fn a_node_that_has_a_newer_map_by_now_is_asked_again() {
        let mut b = Bench::with_map();
        let epoch = b.c.epoch();
        // It had none that the client has not, and has none now
        b.step(2, Message::Map { epoch, map: None });
        b.step(2, Message::Map { epoch: Epoch(epoch.0 - 1), map: None });
        assert_eq!(b.sent(), []);
        b.step(2, Message::Map { epoch: Epoch(epoch.0 + 1), map: None });
        assert_eq!(b.sent(), [(2, b.wants_map())]);
    }

    #[test]
    fn what_waits_goes_to_the_primary_that_a_newer_map_has() {
        let mut b = Bench::with_map();
        let (first, second) = (name(0), name(1));
        b.request(&first);
        b.request(&second);
        b.sent();

        // The first store starts again, and its group goes to the third
        let mut newer = map();
        let primaries = BTreeMap::from([(GroupId { pool: POOL, index: 0 }, n(3))]);
        change(&mut newer, Change::Register { node: n(1), incarnation: Incarnation(2), nonce: 9, primaries });
        b.pass(ms(40));
        b.step(2, told(&newer));
        assert_eq!((b.sent(), b.c.map()), (vec![(3, b.asks(1, &first))], Some(&newer)));
        // It is the operation's time that counts on, not a new one
        assert_eq!(b.c.deadline(), Some(b.now + ms(60)));

        // A map that is no newer is not taken, nor one that cannot be read
        b.step(2, told(&map()));
        b.step(2, Message::Map { epoch: Epoch(99), map: Some(bytes("no map")) });
        assert_eq!(b.c.map(), Some(&newer));
        // ... but whoever says that it has a newer one is asked for it
        assert_eq!(b.sent(), [(2, Message::MapRequest { client: b.c.id(), have: newer.epoch() })]);
    }

    #[test]
    fn an_operation_on_a_group_without_a_primary_waits_for_a_map_that_has_one() {
        let mut b = Bench::new(&[]);
        let mut released = map();
        let group = GroupId { pool: POOL, index: 0 };
        let epoch = released.groups()[&group].epoch;
        change(&mut released, Change::Release { group, epoch });
        b.step(3, told(&released));

        let first = name(0);
        b.request(&first);
        let sent = b.sent();
        assert_eq!((sent.len(), &sent[0].1), (1, &b.wants_map()));
        assert_eq!(b.c.pending[&1].to, None);

        let mut named = released.clone();
        let epoch = named.groups()[&group].epoch;
        change(&mut named, Change::Name { group, epoch, node: n(2) });
        b.step(3, told(&named));
        assert_eq!(b.sent(), [(2, b.asks(1, &first))]);
    }

    #[test]
    fn what_a_client_and_a_node_send_each_other_crosses_the_wire() {
        let id = RequestId { client: 7, number: 3 };
        let messages = [
            Message::MapRequest { client: 7, have: Epoch(4) },
            told(&map()),
            Message::Map { epoch: Epoch(4), map: None },
            Message::Request { id, pool: POOL, op: put("a") },
            Message::Reply { id, result: written(5) },
            Message::Reply { id, result: Err(Error::NotPrimary { epoch: Epoch(6) }) },
        ];
        for message in messages {
            let message = msg::Message::Client(message);
            let packed = wire::encode(&message, wire::VERSION);
            assert_eq!(wire::decode::<msg::Message>(&packed, wire::VERSION), Ok(message));
        }
    }
}
