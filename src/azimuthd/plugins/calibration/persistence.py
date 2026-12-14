"""Write confirmed calibration through the existing profile registry transaction."""
from azimuthd.plugins.preferences import profiles

BLOCK_ID = "audience-calibration"


def change(cfg, actor, *, scope="user", channel=None, entry=None):
    path = cfg["profile_preferences_file"]
    if scope != "user" and actor != cfg.get("owner_user_id"):
        raise ValueError("只有 owner 可以更改全局或频道校准。")
    if scope == "channel":
        profiles._channel(channel)
    def mutate(data):
        if scope == "user":
            users = data.get("users", {})
            if entry is None:
                users.pop(actor, None)
                return
            previous = users.get(actor) or {}
            # Explicit announcement override is an administrator/user setting,
            # not a model inference; recalibration must not replace it.
            if "announce_tool_reuse" in previous:
                users_entry = {**entry, "announce_tool_reuse": previous["announce_tool_reuse"]}
            else:
                users_entry = entry
            data.setdefault("users", {})[actor] = users_entry
            return
        if scope == "channel" and channel not in data["profiles"]:
            if entry is None:
                return
            name = "calibrated-" + channel
            known = {name.casefold() for record in data["profiles"].values()
                     for name in (record["name"], *record["aliases"])}
            while name.casefold() in known:
                name += "-channel"
            data["profiles"][channel] = {"name": name, "aliases": [], "tags": []}
        blocks = profiles._target_blocks(data, scope, channel)
        blocks[:] = [b for b in blocks if b["id"] != BLOCK_ID]
        if entry is not None:
            blocks.extend(entry["blocks"])
    return profiles.update(path, mutate, cfg=cfg, notify=False)


def describe(cfg, actor, *, scope="user", channel=None):
    data = profiles.load(cfg["profile_preferences_file"], cfg)
    if scope == "user":
        blocks = data.get("users", {}).get(actor, {}).get("blocks", [])
    elif scope == "global":
        blocks = data["global"]
    else:
        blocks = data["channels"].get(channel, [])
    return next((b["text"] for b in blocks if b["id"] == BLOCK_ID), "没有已保存的校准。")
