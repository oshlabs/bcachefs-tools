// SPDX-License-Identifier: GPL-2.0

//! What placement costs the leader of the authority, and what it moves, on
//! a map of one pool: when the pool begins, at rest, when a store joins,
//! when one drains and when the pool keeps a copy more.
//!
//!     cargo run --release -p bcachefs-cluster-sim --example placement -- \
//!         256 65536 3 host
//!
//! is 256 stores and 65536 groups of 3 copies, with hosts kept apart. In
//! the place of "host": "disk"; "rack", for racks of four stores; or
//! "uneven", for three racks of which the first has half of the stores. A
//! fifth argument is the disks of each store.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use bcachefs_cluster_core::ids::{Epoch, GroupId, NodeId, Uuid};
use bcachefs_cluster_core::map::{About, Apart, Change, Kind, Map, Policy, Settings, StoreState};
use bcachefs_cluster_core::object::HashKey;
use bcachefs_cluster_core::placement::{self, Target};

/// The targets that the leader writes into the map with one command
/// (authority.rs). It asks placement again before the next.
const BATCH: usize = 256;

fn apply(map: &mut Map, changes: &[Change]) {
    let results = map.apply(Epoch(map.epoch().0 + 1), changes).results;
    assert!(results.iter().all(Result::is_ok), "{:?}", results.iter().find(|r| r.is_err()));
}

#[derive(Default)]
struct Placed {
    calls:   usize,
    /// The copies that went to a store which had none of the group.
    copies:  u32,
    /// The groups that another store is to lead.
    leads:   usize,
    longest: Duration,
    total:   Duration,
}

/// The map goes to its targets as the leader takes it there.
fn place(map: &mut Map) -> Placed {
    let mut p = Placed::default();
    loop {
        let begun = Instant::now();
        let targets = placement::targets(map);
        let took = begun.elapsed();
        (p.calls, p.longest, p.total) = (p.calls + 1, p.longest.max(took), p.total + took);

        let other = |(group, (target, home)): &(GroupId, (Target, NodeId))| {
            let g = &map.groups()[group];
            (&g.target, g.home) != (target, *home)
        };
        let batch: Vec<(GroupId, (Target, NodeId))> = targets.into_iter().filter(other).take(BATCH).collect();
        if batch.is_empty() {
            return p;
        }
        for (group, (target, home)) in &batch {
            let g = &map.groups()[group];
            let had = |store: &NodeId| g.target.get(store).copied().unwrap_or(0);
            p.copies += target.iter().map(|(store, copies)| copies.saturating_sub(had(store)) as u32).sum::<u32>();
            p.leads += (g.home != *home) as usize;
        }
        let changes: Vec<Change> =
            batch.into_iter().map(|(group, (target, home))| Change::Target { group, target, home }).collect();
        apply(map, &changes);
    }
}

/// The least and the most copies that a store keeps, and groups that it
/// leads, of the stores that keep any.
fn spread(map: &Map) -> [(u32, u32); 2] {
    let (mut keeps, mut leads) = (BTreeMap::new(), BTreeMap::new());
    for g in map.groups().values() {
        for (store, copies) in &g.target {
            *keeps.entry(*store).or_insert(0) += *copies as u32;
            leads.entry(*store).or_insert(0);
        }
        *leads.entry(g.home).or_insert(0) += 1;
    }
    [keeps, leads].map(|of| (of.values().copied().min().unwrap_or(0), of.values().copied().max().unwrap_or(0)))
}

fn row(what: &str, p: &Placed, map: &Map) {
    let ms = |d: Duration| d.as_secs_f64() * 1000.0;
    let [keeps, leads] = spread(map).map(|(least, most)| format!("{least}..{most}"));
    println!(
        "{what:<15} {:>7} {:>7} {:>6} {:>11.3} {:>11.3} {keeps:>14} {leads:>12}",
        p.copies,
        p.leads,
        p.calls,
        ms(p.longest),
        ms(p.total)
    );
}

fn usage() -> ! {
    eprintln!("usage: placement STORES GROUPS COPIES host|disk|rack|uneven [DISKS]");
    std::process::exit(2)
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let number = |at: usize| args.get(at).and_then(|arg| arg.parse::<u32>().ok()).filter(|n| *n > 0);
    let (Some(stores), Some(groups), Some(copies)) = (number(0), number(1), number(2)) else { usage() };
    let Ok(copies) = u8::try_from(copies) else { usage() };
    let disks = match args.get(4) {
        Some(_) => number(4).and_then(|disks| u8::try_from(disks).ok()).unwrap_or_else(|| usage()),
        None => 1,
    };
    let (apart, rack): (Apart, fn(u32, u32) -> u32) = match args.get(3).map(String::as_str) {
        Some("host") => (Apart::Host, |_, _| 0),
        Some("disk") => (Apart::Disk, |_, _| 0),
        Some("rack") => (Apart::Rack, |store, stores| store % (stores / 4).max(3)),
        Some("uneven") => (Apart::Rack, |store, _| [0, 0, 1, 2][store as usize % 4]),
        _ => usage(),
    };

    let uuid = |store: u32| Uuid(u128::from(store).to_le_bytes());
    let about = |store: u32| {
        let rack = format!("rack{}", rack(store, stores));
        About { rack, capacity: 1 << 40, max_copies: disks, ..About::default() }
    };
    let join = |map: &mut Map, store: u32| {
        apply(map, &[Change::Join { uuid: uuid(store), kind: Kind::Store, about: about(store) }]);
        apply(map, &[Change::Up { node: NodeId(store) }]);
    };
    let mut map = Map::bootstrap(Uuid([9; 16]), 1, Settings::default(), uuid(1), about(1));
    apply(&mut map, &[Change::Up { node: NodeId(1) }]);
    (2..=stores).for_each(|store| join(&mut map, store));

    // The groups begin on stores next to each other, whatever the pool
    // keeps apart, and the first of them leads
    let wide = u32::from(copies).min(stores);
    let group = |index: u32| {
        let mut target: Target = (0..wide).map(|next| (NodeId((index + next) % stores + 1), 1)).collect();
        let first = NodeId(index % stores + 1);
        target.insert(first, copies - wide as u8 + 1);
        (target, first)
    };
    let policy = Policy { copies, min: copies.min(2).min(wide as u8), apart };
    let begin = (0..groups).map(group).collect();
    apply(&mut map, &[Change::CreatePool { name: "pool".into(), key: HashKey([0; 16]), policy, groups: begin }]);

    println!("{stores} stores, {groups} groups of {copies} copies, {}", args[3]);
    println!(
        "{:<15} {:>7} {:>7} {:>6} {:>11} {:>11} {:>14} {:>12}",
        "", "copies", "leads", "calls", "longest ms", "total ms", "a store keeps", "and leads"
    );
    row("the pool begins", &place(&mut map), &map);

    let mut rest: Vec<Placed> = (0..5).map(|_| place(&mut map)).collect();
    rest.sort_by_key(|p| p.longest);
    row("at rest", &rest[2], &map);

    join(&mut map, stores + 1);
    row("a store joins", &place(&mut map), &map);

    apply(&mut map, &[Change::State { node: NodeId(1), state: StoreState::Draining }]);
    row("a store drains", &place(&mut map), &map);

    let pool = *map.pools().keys().next().expect("the pool");
    apply(&mut map, &[Change::SetPolicy { pool, policy: Policy { copies: copies + 1, ..policy } }]);
    row("a copy more", &place(&mut map), &map);
}
