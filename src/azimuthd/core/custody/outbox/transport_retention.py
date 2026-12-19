"""Track and reclaim derived transport copies after native delivery."""
from pathlib import Path
import time

from azimuthd.core.edge.ports.contracts import part_media_paths

def generated_paths(original,planned,directory):
    if not directory:return ()
    root=Path(directory).resolve();sources={Path(mp).resolve() for p in original for mp in part_media_paths(p) if not mp.startswith('asset://')}
    return tuple(Path(mp).resolve() for p in planned if p.kind=='image' for mp in part_media_paths(p)
                 if not mp.startswith('asset://') and Path(mp).resolve() not in sources and Path(mp).resolve().is_relative_to(root))


def track_generated(store,delivery_id,original,planned,directory):
    now=time.time()
    for path in generated_paths(original,planned,directory):
        store.db.execute('INSERT OR IGNORE INTO generated_assets VALUES(?,?,?)',(str(path),delivery_id,now))


def discard_uncommitted(original,planned,directory):
    for path in generated_paths(original,planned,directory):
        path.unlink(missing_ok=True)


def release_transport(store, delivery_id=None, *, sweep_assets=True):
    """Drop completed wire copies, keeping the semantic source and receipts."""
    if delivery_id:
        state=store.db.execute('SELECT state FROM deliveries WHERE delivery_id=?',(delivery_id,)).fetchone()
        if not state or state[0]!='delivered':return
        store.db.execute('UPDATE delivery_parts SET transport_payload=NULL,derived_paths=NULL WHERE delivery_id=?',(delivery_id,))
    if not sweep_assets:return
    for asset in store.db.execute("SELECT a.* FROM generated_assets a JOIN deliveries d USING(delivery_id) WHERE d.state='delivered'").fetchall():
        path=asset['path']
        pending=store.db.execute('''SELECT 1 FROM delivery_parts p JOIN deliveries d USING(delivery_id)
            WHERE d.state!='delivered' AND json_extract(p.transport_payload,'$.path')=?
            UNION ALL SELECT 1 FROM delivery_parts p,json_each(coalesce(json_extract(p.transport_payload,'$.files'),'[]')) f JOIN deliveries d USING(delivery_id)
            WHERE d.state!='delivered' AND json_extract(f.value,'$.path')=?
            UNION ALL SELECT 1 FROM deliveries d,json_each(d.parts) j WHERE d.state!='delivered' AND json_extract(j.value,'$.path')=?
            UNION ALL SELECT 1 FROM deliveries d,json_each(d.parts) j,json_each(coalesce(json_extract(j.value,'$.files'),'[]')) f
            WHERE d.state!='delivered' AND json_extract(f.value,'$.path')=?
            UNION ALL SELECT 1 FROM inbox i,json_each(i.parts) j WHERE i.state IN ('preparing','queued','staged','processing','unknown','buffered') AND json_extract(j.value,'$.path')=?
            UNION ALL SELECT 1 FROM inbox i,json_each(i.parts) j,json_each(coalesce(json_extract(j.value,'$.files'),'[]')) f
            WHERE i.state IN ('preparing','queued','staged','processing','unknown','buffered') AND json_extract(f.value,'$.path')=? LIMIT 1''',(path,path,path,path,path,path)).fetchone()
        if not pending:
            Path(path).unlink(missing_ok=True)
            store.db.execute('DELETE FROM generated_assets WHERE path=?',(path,))
