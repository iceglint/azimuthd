from __future__ import annotations
from azimuthd.surfaces.qq.gateway.endpoints import onebot_http_url
import asyncio,json,re
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import parse_qs,urlsplit
import httpx
from azimuthd.core.authority.grants.files.authority import FileError, PlatformRejected
from azimuthd.core.authority.grants.files.transport import display_name, failure_diagnostics
from azimuthd.surfaces.qq.gateway.protocol.artifacts import ArtifactService

class QQFiles:
    allow_catalogue_delta: bool = False

    def __init__(self, registry_file, *, client_factory=httpx.AsyncClient, allow_catalogue_delta: bool = False):
        self.registry_file = Path(registry_file)
        self.client_factory = client_factory
        self.allow_catalogue_delta = allow_catalogue_delta

    def transport(self, group):
        # A live adapter lease is authoritative for its own binding; stale fleet
        # inventories cannot make a functioning current-group upload disappear.
        if group in getattr(self, "bound_transports", {}):
            return self.bound_transports[group]
        try:
            registry = json.loads(self.registry_file.read_text())
        except (OSError, ValueError):
            registry = {'controllers': []}
        paths = []
        for row in registry["controllers"]:
            if row.get("lifecycle") == "active" and group in [str(g) for g in row.get("group_ids", [])]:
                paths.append(Path(row["config"]))
        for path in dict.fromkeys(paths):
            try:
                cfg = json.loads(path.read_text())
                if group in cfg.get("bindings", {}):
                    return cfg.get("napcat_base_url") or onebot_http_url()
            except (OSError, ValueError):
                continue
        raise FileError("qq_group_not_registered", 404)

    async def target(self, raw, *, context=None):
        if isinstance(raw, str):
            raw = {"group_id": raw}
        if not isinstance(raw, dict) or set(raw) - {"platform", "group_id", "folder_id"}:
            raise FileError("invalid_qq_target")
        group = str(raw.get("group_id") or "")
        if not group.isdigit() or int(group) <= 0:
            raise FileError("invalid_qq_group")
        if context and context["platform"] == "qq" and str(context["default_target"]["group_id"]) == group:
            base = context.get("napcat_base_url")
            if not base:
                raise FileError("qq_upload_transport_unavailable", 503)
            self.bound_transports = getattr(self, "bound_transports", {})
            self.bound_transports[group] = base
        self.transport(group)
        target = {"platform": "qq", "group_id": group}
        if raw.get("folder_id"):
            target["folder_id"] = str(raw["folder_id"])
        return target

    async def call(self, client, base, method, payload):
        response = await client.post(base.rstrip("/") + "/" + method, json=payload)
        body = response.json()
        if not response.is_success or body.get("status") != "ok" or int(body.get("retcode") or 0) != 0:
            failure = PlatformRejected if method == 'upload_group_file' else FileError
            raise failure("qq:" + method + ":rejected", 502)
        return body.get("data") or {}

    async def files(self, client, base, target):
        payload = {"group_id": int(target["group_id"])}
        if target.get("folder_id"):
            payload["folder_id"] = target["folder_id"]
            method = "get_group_files_by_folder"
        else:
            method = "get_group_root_files"
        result = await self.call(client, base, method, payload)
        return result.get("files") or []

    async def inspect(self, receipt):
        # Strict mode requires platform_accepted or file_id; RecoverableQQFiles
        # relaxes attribution to a single new matching entry after before_ids.
        if self.allow_catalogue_delta:
            if not receipt.get('file_id') and 'before_ids' not in receipt:
                return None
        elif not receipt.get('file_id') and not receipt.get('platform_accepted'):
            return None
        target = receipt["target"]
        async with self.client_factory(timeout=60, trust_env=False) as client:
            files = await self.files(client, self.transport(target["group_id"]), target)
        matches = [f for f in files if str(f.get("file_name")) == receipt["name"] and
                   int(f.get("file_size", -1)) == receipt["size"] and
                   str(f.get("file_id")) not in receipt.get("before_ids", []) and
                   (not receipt.get("file_id") or str(f.get("file_id")) == receipt["file_id"])]
        if len(matches) == 1:
            confirmed = {**receipt, "ok": True, "status": "confirmed", "file_id": str(matches[0]["file_id"])}
            if self.allow_catalogue_delta:
                confirmed["confirmation_basis"] = "group_file_catalogue"
            confirmed.pop("before_ids", None)
            return confirmed
        return None

    async def upload(self, source, receipt, comment, checkpoint):
        # Reuse the existing NapCat streaming implementation; source is an open
        # fd path, so no local staging or symlink reopen can copy host files.
        from azimuthd.surfaces.qq.gateway.protocol.artifacts import ArtifactService
        target = receipt["target"]
        base = self.transport(target["group_id"])
        streamer = object.__new__(ArtifactService)
        streamer.config = SimpleNamespace(napcat_base_url=base)
        async with self.client_factory(timeout=60, trust_env=False) as client:
            before = await self.files(client, base, target)
            receipt = {**receipt, "before_ids": [str(f["file_id"]) for f in before
                if str(f.get("file_name")) == receipt["name"] and int(f.get("file_size", -1)) == receipt["size"]], "stage": "bytes"}
            checkpoint(receipt)
            resource = await streamer._stream_resource(client, source, size=receipt["size"], transport_name=receipt["name"])
            receipt["stage"] = "sharing"
            checkpoint(receipt)
            payload = {"group_id": int(target["group_id"]), "file": resource, "name": receipt["name"]}
            if target.get("folder_id"):
                payload["folder"] = target["folder_id"]
            from azimuthd.core.edge.ports.managed_transport import before_write
            before_write()
            data = await self.call(client, base, "upload_group_file", payload)
            receipt['platform_accepted'] = True
            if data.get("file_id"):
                receipt["file_id"] = str(data["file_id"])
            checkpoint(receipt)
        for attempt in range(8):
            confirmed = await self.inspect(receipt)
            if confirmed:
                return confirmed
            await asyncio.sleep(min(1 + attempt, 3))
        raise FileError("qq_group_file_not_confirmed", 502)
