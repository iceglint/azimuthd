//! A call borrows authority, never a SQLite snapshot. Drop the connection
//! before touching the network or waiting for a child.
use super::Binding;
use crate::Result;
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use std::{
    fs,
    time::{SystemTime, UNIX_EPOCH},
};

pub type Owner = (String, String); // task, token; never log or put in helper argv
const MISSING: &str = "No active task lease for this native session";

impl Binding {
    pub async fn owner(&self) -> Result<Owner> {
        let binding = self.clone();
        tokio::task::spawn_blocking(move || binding.lookup()).await?
    }

    fn lookup(&self) -> Result<Owner> {
        // SQLITE_OPEN_READONLY is mode=ro without interpreting a filename
        // containing '?' or '#' as URI options.
        let db = Connection::open_with_flags(&self.database, OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(|_| "unable to open database file")?;
        db.pragma_update(None, "query_only", true)?;
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs_f64();
        let row = db.query_row(
            "SELECT l.task_id,l.token,json_extract(l.context,'$.pid'),json_extract(l.context,'$.birth')
             FROM leases l JOIN turns t ON t.turn_id=l.task_id AND t.session_id=l.session_id
             JOIN sessions s ON s.session_id=l.session_id
             WHERE l.session_id=? AND l.active=1 AND l.expires>? AND t.state='running'
             AND json_extract(l.context,'$.execution_generation') IS ?
             ORDER BY l.rowid DESC LIMIT 1",
            params![self.session, now, self.generation],
            |r| Ok(((r.get(0)?, r.get(1)?), r.get::<_,i64>(2).ok(), r.get::<_,String>(3).ok()))
        ).optional()?;
        let Some((owner, pid, birth)) = row else {
            return Err(format!("{MISSING}: {}", self.diagnosis(&db, now)?).into());
        };
        if self.generation.is_some() {
            let worker = db.query_row(
                "SELECT pid,birth FROM workers WHERE session_id=? AND state IN ('running','idle')",
                [&self.session], |r| Ok((r.get::<_,i64>(0)?, r.get::<_,String>(1)?))
            ).optional()?;
            let expected = pid.zip(birth);
            if worker.is_none() || worker != expected || !worker.is_some_and(|(p, b)| alive(p, &b))
            {
                return Err(format!("{MISSING}: worker_changed").into());
            }
        }
        Ok(owner)
    }

    fn diagnosis(&self, db: &Connection, now: f64) -> Result<String> {
        let row = db
            .query_row(
                "SELECT l.active,l.expires,t.state FROM leases l
             LEFT JOIN turns t ON t.turn_id=l.task_id AND t.session_id=l.session_id
             JOIN sessions s ON s.session_id=l.session_id
             WHERE l.session_id=? ORDER BY l.rowid DESC LIMIT 1",
                [&self.session],
                |r| {
                    Ok((
                        r.get::<_, bool>(0)?,
                        r.get::<_, f64>(1)?,
                        r.get::<_, Option<String>>(2)?,
                    ))
                },
            )
            .optional()?;
        Ok(match row {
            None => "no_lease_found".into(),
            Some((false, ..)) => "lease_inactive".into(),
            Some((_, expires, _)) if expires <= now => {
                format!("lease_expired(expired_at={expires:.3}, now={now:.3})")
            }
            Some((_, _, state)) if state.as_deref() != Some("running") => format!(
                "task_not_running(state={})",
                state.as_deref().unwrap_or("missing")
            ),
            _ => "lease_changed_during_lookup".into(),
        })
    }
}

// Same identity as boot_process_birth: comm can itself contain ')' or spaces.
fn alive(pid: i64, expected: &str) -> bool {
    let Ok(stat) = fs::read_to_string(format!("/proc/{pid}/stat")) else {
        return false;
    };
    let Ok(boot) = fs::read_to_string("/proc/sys/kernel/random/boot_id") else {
        return false;
    };
    let Some((_, tail)) = stat.rsplit_once(')') else {
        return false;
    };
    let mut fields = tail.split_whitespace();
    !matches!(fields.next(), None | Some("Z" | "X"))
        && fields
            .nth(18)
            .is_some_and(|tick| format!("{}:{tick}", boot.trim()) == expected)
}
