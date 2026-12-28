//! Contract model for streams: per-partition ordering, monotonic offsets,
//! replay from committed positions and retention.
//!
//! Models the design constraints in README.md: durable partitioned streams,
//! retention, replay, consumer groups and explicit acknowledgment
//! policies. Ordering is per-partition; offsets are monotonic; a consumer
//! replays from its committed position; retention trims the head and stale
//! consumers reset rather than reading gone history.
use std::collections::BTreeMap;

#[derive(Debug, PartialEq, Eq, Clone)]
enum Read {
    Message(u64, u64), // (offset, value)
    End,               // no more messages from this position
    BelowRetention,    // committed position is older than the trimmed head
}

struct Partition {
    log: BTreeMap<u64, u64>, // offset -> value
    next: u64,               // next offset to assign (monotonic)
}

impl Partition {
    fn new() -> Partition {
        Partition { log: BTreeMap::new(), next: 0 }
    }
    fn append(&mut self, value: u64) -> u64 {
        let off = self.next;
        self.log.insert(off, value);
        self.next += 1;
        off
    }
    fn head(&self) -> u64 {
        self.log.keys().next().copied().unwrap_or(self.next)
    }
}

struct Stream {
    partitions: BTreeMap<u32, Partition>,
    retention: u64, // keep at least this many entries per partition
}

impl Stream {
    fn new(retention: u64) -> Stream {
        Stream { partitions: BTreeMap::new(), retention }
    }

    fn append(&mut self, part: u32, value: u64) -> u64 {
        self.partitions.entry(part).or_insert_with(Partition::new).append(value)
    }

    /// Read from a consumer position. Explicit acks: the caller commits
    /// positions separately; reads are always in offset order.
    fn read(&self, part: u32, from: u64) -> Read {
        match self.partitions.get(&part) {
            None => Read::End,
            Some(p) => {
                if from < p.head() {
                    return Read::BelowRetention; // history below retention is gone
                }
                match p.log.get(&from) {
                    Some(v) => Read::Message(from, *v),
                    None => Read::End,
                }
            }
        }
    }

    /// Retention: trim each partition so at least `retention` entries
    /// remain. Trimming never reorders or renumbers what is left.
    fn trim(&mut self) {
        for p in self.partitions.values_mut() {
            let keep_from = p.next.saturating_sub(self.retention);
            p.log.retain(|off, _| *off >= keep_from);
        }
    }
}

#[test]
fn offsets_are_monotonic_and_ordering_is_per_partition() {
    let mut s = Stream::new(100);
    // Interleaved appends across partitions: each partition's offsets are
    // its own, monotonic, and values read back in append order.
    let a0 = s.append(0, 10);
    let b0 = s.append(1, 20);
    let a1 = s.append(0, 11);
    let a2 = s.append(0, 12);
    assert_eq!((a0, a1, a2), (0, 1, 2));
    assert_eq!(b0, 0); // partition 1 has its own offset space
    let mut pos = 0;
    let mut got = Vec::new();
    while let Read::Message(off, v) = s.read(0, pos) {
        got.push(v);
        pos = off + 1;
    }
    assert_eq!(got, vec![10, 11, 12]); // per-partition ordering preserved
}

#[test]
fn replay_starts_at_the_committed_position_and_acks_are_explicit() {
    let mut s = Stream::new(100);
    for i in 0..5 {
        s.append(0, i);
    }
    // Consumer commits position 2 after processing 0..=1.
    let mut committed = 2u64;
    let mut replayed = Vec::new();
    let mut pos = committed;
    while let Read::Message(off, v) = s.read(0, pos) {
        replayed.push(v);
        pos = off + 1;
    }
    assert_eq!(replayed, vec![2, 3, 4]); // 0 and 1 are not replayed
    committed = pos; // explicit commit of what was processed

    // A consumer behind the head replays exactly the unacked tail.
    let mut pos2 = 3;
    let mut tail = Vec::new();
    while let Read::Message(off, v) = s.read(0, pos2) {
        tail.push(v);
        pos2 = off + 1;
    }
    assert_eq!(tail, vec![3, 4]);
    // Reading past the end is End, not an error.
    assert_eq!(s.read(0, committed), Read::End);
    assert_eq!(s.read(7, committed), Read::End); // unknown partition
}

#[test]
fn retention_trims_history_and_stale_consumers_reset() {
    let mut s = Stream::new(3);
    for i in 0..10 {
        s.append(0, i);
    }
    s.trim();
    // Oldest entries are gone; the surviving window is the last 3.
    assert_eq!(s.read(0, 0), Read::BelowRetention);
    assert_eq!(s.read(0, 7), Read::Message(7, 7));
    assert_eq!(s.read(0, 8), Read::Message(8, 8));
    assert_eq!(s.read(0, 9), Read::Message(9, 9));
    assert_eq!(s.read(0, 10), Read::End);

    // A consumer committed at a trimmed position resets to the head and
    // resumes from the oldest retained entry — gone history is never
    // re-read.
    let stale = 1u64;
    assert_eq!(s.read(0, stale), Read::BelowRetention);
    let head = s.partitions[&0].head();
    let mut resumed = Vec::new();
    let mut pos = head;
    while let Read::Message(off, v) = s.read(0, pos) {
        resumed.push(v);
        pos = off + 1;
    }
    assert_eq!(resumed, vec![7, 8, 9]);
}