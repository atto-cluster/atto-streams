//! One SQLite file per actor, on a single local filesystem. Each new grant
//! must come from an external authority. Never elect by incrementing a local epoch.
use rusqlite::{params, Connection, OptionalExtension, Result, TransactionBehavior};
use std::path::Path;
#[derive(Debug, PartialEq, Eq)]
pub enum Outcome {
    Applied,
    Duplicate,
    Conflict,
    Stale,
}
pub struct Log {
    db: Connection,
    epoch: u64,
    inc: u64,
}
impl Log {
    pub fn activate(path: &Path, epoch: u64, inc: u64) -> Result<Self> {
        if epoch == 0 || inc == 0 {
            return Err(rusqlite::Error::InvalidQuery);
        }
        let mut db = Connection::open(path)?;
        db.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;
 CREATE TABLE IF NOT EXISTS owner(id INTEGER PRIMARY KEY CHECK(id=1),epoch BLOB,inc BLOB);
 CREATE TABLE IF NOT EXISTS events(seq INTEGER PRIMARY KEY,sender BLOB,delivery BLOB,value BLOB, UNIQUE(sender,delivery));
 CREATE TABLE IF NOT EXISTS offsets(consumer TEXT PRIMARY KEY,pos INTEGER);
 CREATE TABLE IF NOT EXISTS counter(id INTEGER PRIMARY KEY CHECK(id=1),total BLOB);
 INSERT OR IGNORE INTO counter VALUES(1,zeroblob(8));")?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if tx.execute("INSERT INTO owner VALUES(1,?1,?2) ON CONFLICT(id) DO UPDATE SET epoch=excluded.epoch,inc=excluded.inc WHERE owner.epoch<excluded.epoch AND owner.inc!=excluded.inc",params![epoch.to_be_bytes(),inc.to_be_bytes()])?!=1{return Err(rusqlite::Error::InvalidQuery)}
        tx.commit()?;
        Ok(Self { db, epoch, inc })
    }
    pub fn apply(&mut self, sender: u64, id: u64, value: u64) -> Result<Outcome> {
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let valid: bool = tx.query_row(
            "SELECT epoch=?1 AND inc=?2 FROM owner WHERE id=1",
            params![self.epoch.to_be_bytes(), self.inc.to_be_bytes()],
            |r| r.get(0),
        )?;
        if !valid {
            return Ok(Outcome::Stale);
        }
        let prior: Option<[u8; 8]> = tx
            .query_row(
                "SELECT value FROM events WHERE sender=?1 AND delivery=?2",
                params![sender.to_be_bytes(), id.to_be_bytes()],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(v) = prior {
            return Ok(if v == value.to_be_bytes() {
                Outcome::Duplicate
            } else {
                Outcome::Conflict
            });
        }
        let total: [u8; 8] =
            tx.query_row("SELECT total FROM counter WHERE id=1", [], |r| r.get(0))?;
        let sum = u64::from_be_bytes(total)
            .checked_add(value)
            .ok_or(rusqlite::Error::InvalidQuery)?;
        tx.execute(
            "INSERT INTO events(sender,delivery,value) VALUES(?,?,?)",
            params![sender.to_be_bytes(), id.to_be_bytes(), value.to_be_bytes()],
        )?;
        tx.execute("UPDATE counter SET total=? WHERE id=1", [sum.to_be_bytes()])?;
        tx.commit()?;
        Ok(Outcome::Applied)
    }
    pub fn total(&self) -> Result<u64> {
        self.db
            .query_row("SELECT total FROM counter WHERE id=1", [], |r| r.get(0))
            .map(u64::from_be_bytes)
    }
    pub fn next(&self, consumer: &str) -> Result<Option<(i64, u64)>> {
        self.db.query_row("SELECT seq,value FROM events WHERE seq>COALESCE((SELECT pos FROM offsets WHERE consumer=?),0) ORDER BY seq LIMIT 1",[consumer],|r|Ok((r.get(0)?,u64::from_be_bytes(r.get(1)?)))).optional()
    }
    pub fn ack(&mut self, consumer: &str, seq: i64) -> Result<bool> {
        Ok(self.db.execute("INSERT INTO offsets SELECT ?1,?2 WHERE ?2=(SELECT MIN(seq) FROM events WHERE seq>COALESCE((SELECT pos FROM offsets WHERE consumer=?1),0)) AND EXISTS(SELECT 1 FROM owner WHERE epoch=?3 AND inc=?4) ON CONFLICT(consumer) DO UPDATE SET pos=excluded.pos",params![consumer,seq,self.epoch.to_be_bytes(),self.inc.to_be_bytes()])?==1)
    }
}
#[test]
fn restart_replay_and_fence() -> Result<()> {
    let d = tempfile::tempdir().unwrap();
    let path = d.path().join("actor");
    let mut a = Log::activate(&path, 1, 4)?;
    assert_eq!(a.apply(1, 1, 10)?, Outcome::Applied);
    assert_eq!(a.apply(1, 2, 20)?, Outcome::Applied);
    assert!(!a.ack("x", 2)?);
    assert!(a.ack("x", 1)?);
    assert!(!a.ack("x", 1)?);
    assert!(Log::activate(&path, 1, 5).is_err());
    let mut b = Log::activate(&path, 2, 5)?;
    assert_eq!(a.apply(1, 3, 30)?, Outcome::Stale);
    assert!(!a.ack("x", 2)?);
    assert_eq!(b.next("x")?, Some((2, 20)));
    assert_eq!(b.next("y")?, Some((1, 10)));
    assert_eq!(b.apply(1, 2, 20)?, Outcome::Duplicate);
    assert_eq!(b.apply(1, 2, 21)?, Outcome::Conflict);
    assert!(b.apply(1, 3, u64::MAX).is_err());
    assert_eq!(b.total()?, 30);
    Ok(())
}
