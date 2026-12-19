"""Keep hidden personal cards out of other speakers' native histories."""
def input_actor(kind, actor):
    """Only a human input can select a personal calibration profile."""
    return actor if kind == "user" else None


def turn_actor(box):
    if box is None:
        return None
    actors = {input_actor(item.kind, item.actor) for item in box.items}
    return next(iter(actors)) if len(actors) == 1 else None


def native_actor(store, harness, native_id):
    if not native_id:
        return None
    row = store.db.execute("SELECT actor FROM calibration_native_actors WHERE harness=? AND native_id=?",
                           (harness, native_id)).fetchone()
    return row[0] if row else None


def mark_native(store, harness, native_id, actor):
    if actor and native_id:
        store.db.execute("INSERT OR IGNORE INTO calibration_native_actors VALUES(?,?,?)",
                         (harness, native_id, actor))
        if native_actor(store, harness, native_id) != actor:
            raise RuntimeError("native calibration actor mismatch")
