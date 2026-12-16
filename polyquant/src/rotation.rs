use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OpenFlags, Transaction, TransactionBehavior, params};
use std::{fs::File, path::PathBuf};

fn segment_path(db: &Connection, token: &str) -> Result<PathBuf> {
    ensure!(
        token.len() == 32 && token.bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid tape segment name"
    );
    let path = db
        .path()
        .filter(|s| !s.is_empty())
        .context("rotation requires a file database")?;
    Ok(PathBuf::from(format!("{path}-{token}.sqlite")))
}

fn install(db: &Connection) -> Result<()> {
    let tx = Transaction::new_unchecked(db, TransactionBehavior::Immediate)?;
    tx.execute_batch(
        "CREATE TABLE tape_segments(first_id INTEGER PRIMARY KEY,last_id INTEGER NOT NULL,token TEXT NOT NULL UNIQUE);
         CREATE TABLE tape_size(id INTEGER PRIMARY KEY,bytes INTEGER NOT NULL);
         INSERT INTO tape_size SELECT 1,coalesce(sum(length(batch)),0) FROM tape;
         CREATE TRIGGER tape_insert AFTER INSERT ON tape BEGIN
           UPDATE tape_size SET bytes=bytes+length(new.batch) WHERE id=1;
         END;"
    )?;
    tx.commit()?;
    Ok(())
}

pub fn rotate(db: &Connection, limit_mib: u64) -> Result<()> {
    if limit_mib == 0 {
        return Ok(());
    }
    let threshold = i64::try_from(limit_mib)?
        .checked_mul(1 << 20)
        .context("oversized rotation limit")?;
    if !db.table_exists(Some("main"), "tape_segments")? {
        install(db)?
    }
    let bytes: i64 = db.query_row("SELECT bytes FROM tape_size WHERE id=1", [], |r| r.get(0))?;
    if bytes < threshold {
        return Ok(());
    }

    let tx = Transaction::new_unchecked(db, TransactionBehavior::Immediate)?;
    let first: i64 = tx.query_row(
        "SELECT coalesce(max(last_id),0)+1 FROM tape_segments",
        [],
        |r| r.get(0),
    )?;
    let tail: i64 = tx.query_row("SELECT max(id) FROM tape", [], |r| r.get(0))?;
    if first == tail {
        return Ok(());
    }
    ensure!(tail > first, "tape truncated");
    let token: String = tx.query_row("SELECT lower(hex(randomblob(16)))", [], |r| r.get(0))?;
    let path = segment_path(db, &token)?;
    let file = File::create_new(&path).with_context(|| format!("creating {}", path.display()))?;
    let mut part = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    part.execute_batch(
        "PRAGMA journal_mode=DELETE;
         PRAGMA synchronous=FULL;
         CREATE TABLE segment(token TEXT PRIMARY KEY NOT NULL);
         CREATE TABLE tape(id INTEGER PRIMARY KEY,n INTEGER NOT NULL,batch BLOB NOT NULL);",
    )?;
    let destination = part.transaction()?;
    destination.execute("INSERT INTO segment VALUES(?)", [&token])?;
    {
        let mut copy = destination.prepare("INSERT INTO tape VALUES(?1,?2,?3)")?;
        let mut source = tx.prepare("SELECT id,n,batch FROM tape WHERE id<? ORDER BY id")?;
        let mut rows = source.query([tail])?;
        let mut expected = first;
        while let Some(row) = rows.next()? {
            ensure!(
                row.get::<_, i64>(0)? == expected,
                "missing batch {expected} before rotation"
            );
            copy.execute(params![
                expected,
                row.get::<_, i64>(1)?,
                row.get_ref(2)?.as_blob()?
            ])?;
            expected += 1;
        }
        ensure!(expected == tail, "missing tail before rotation");
    }
    destination.commit()?;
    part.close().map_err(|(_, err)| err)?;
    file.sync_all()?;
    File::open(path.parent().context("missing archive directory")?)?.sync_all()?;

    tx.execute(
        "INSERT INTO tape_segments VALUES(?,?,?)",
        params![first, tail - 1, token],
    )?;
    tx.execute("DELETE FROM tape WHERE id<?", [tail])?;
    tx.execute(
        "UPDATE tape_size SET bytes=(SELECT length(batch) FROM tape WHERE id=?) WHERE id=1",
        [tail],
    )?;
    tx.commit()?;
    Ok(())
}

pub fn archives(db: &Connection, mut f: impl FnMut(&[u8], i64) -> Result<()>) -> Result<usize> {
    if !db.table_exists(Some("main"), "tape_segments")? {
        return Ok(0);
    }
    let mut query =
        db.prepare("SELECT first_id,last_id,token FROM tape_segments ORDER BY first_id")?;
    let mut segments = query.query([])?;
    let mut count = 0i64;
    while let Some(segment) = segments.next()? {
        let first: i64 = segment.get(0)?;
        let last: i64 = segment.get(1)?;
        let token: String = segment.get(2)?;
        ensure!(
            count.checked_add(1) == Some(first) && last >= first,
            "missing or overlapping segment before {first}"
        );
        let path = segment_path(db, &token)?;
        let part = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY)
            .with_context(|| format!("reading {}", path.display()))?;
        let identity: String = part.query_row("SELECT token FROM segment", [], |r| r.get(0))?;
        ensure!(token == identity, "wrong segment at batch {first}");
        let mut stmt = part.prepare("SELECT id,n,batch FROM tape ORDER BY id")?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            count = count.checked_add(1).context("batch index overflow")?;
            ensure!(
                count <= last && row.get::<_, i64>(0)? == count,
                "archive sequence error at {count}"
            );
            f(row.get_ref(2)?.as_blob()?, row.get(1)?)?;
        }
        ensure!(count == last, "truncated segment ending at {last}");
    }
    Ok(usize::try_from(count)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn restart_with_multiple_archives_and_corruption() -> Result<()> {
        let tmp = std::env::temp_dir().join(format!(
            "polyquant-rotation-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos()
        ));
        std::fs::create_dir(&tmp)?;
        let path = tmp.join("tape.sqlite");
        {
            let db = Connection::open(&path)?;
            db.execute_batch("PRAGMA journal_mode=WAL;CREATE TABLE tape(id INTEGER PRIMARY KEY,n INTEGER,batch BLOB NOT NULL);")?;
            for i in 1..=4u8 {
                db.execute(
                    "INSERT INTO tape(n,batch) VALUES(?,?)",
                    params![i, vec![i; 600_000]],
                )?;
                ensure!(db.last_insert_rowid() == i64::from(i));
                rotate(&db, 1)?;
            }
        }
        let db = Connection::open(&path)?;
        let mut values = vec![];
        assert_eq!(
            archives(&db, |data, n| {
                assert_eq!(data.len(), 600_000);
                values.push((n, data[0]));
                Ok(())
            })?,
            3
        );
        assert_eq!(values, [(1, 1), (2, 2), (3, 3)]);
        let tail: i64 = db.query_row("SELECT id FROM tape", [], |row| row.get(0))?;
        assert_eq!(tail, 4);
        let token: String = db.query_row(
            "SELECT token FROM tape_segments WHERE first_id=2",
            [],
            |row| row.get(0),
        )?;
        let part = segment_path(&db, &token)?;
        Connection::open(part)?.execute("DELETE FROM tape", [])?;
        assert!(archives(&db, |_, _| Ok(())).is_err());
        drop(db);
        std::fs::remove_dir_all(tmp)?;
        Ok(())
    }
}
