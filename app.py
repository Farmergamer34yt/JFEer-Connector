import json
import os
import time
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any, Dict, List, Optional

import docker
import httpx
import yaml
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel

app = FastAPI(title="JFeer Connector", version="1.0.0")
templates = Jinja2Templates(directory="templates")

HOST_IP = os.getenv("HOST_IP", "127.0.0.1")
HOST_APPDATA_PATH = os.getenv("HOST_APPDATA_PATH", "/DATA/AppData")
CONTAINER_APPDATA = Path("/host_appdata")
STATE_FILE = Path("/app/data/state.json")

# Known container signatures
SERVICE_CATALOG = {
    "sonarr":      {"category": "arr", "default_port": 8989, "api_ver": "v3", "label": "Sonarr (TV)"},
    "radarr":      {"category": "arr", "default_port": 7878, "api_ver": "v3", "label": "Radarr (Movies)"},
    "lidarr":      {"category": "arr", "default_port": 8686, "api_ver": "v1", "label": "Lidarr (Music)"},
    "readarr":     {"category": "arr", "default_port": 8787, "api_ver": "v1", "label": "Readarr (Books)"},
    "prowlarr":    {"category": "arr", "default_port": 9696, "api_ver": "v1", "label": "Prowlarr (Indexers)"},
    "bazarr":      {"category": "arr", "default_port": 6767, "api_ver": "v1", "label": "Bazarr (Subtitles)"},
    "jellyseerr":  {"category": "request", "default_port": 5055, "api_ver": "v1", "label": "Jellyseerr"},
    "overseerr":   {"category": "request", "default_port": 5055, "api_ver": "v1", "label": "Overseerr"},
    "jellyfin":    {"category": "media", "default_port": 8096, "api_ver": "jf", "label": "Jellyfin"},
    "plex":        {"category": "media", "default_port": 32400, "api_ver": "plex", "label": "Plex"},
    "emby":        {"category": "media", "default_port": 8096, "api_ver": "emby", "label": "Emby"},
    "qbittorrent": {"category": "downloader", "default_port": 8080, "api_ver": "qbt", "label": "qBittorrent"},
    "sabnzbd":     {"category": "downloader", "default_port": 8080, "api_ver": "sab", "label": "SABnzbd"},
    "deluge":      {"category": "downloader", "default_port": 8112, "api_ver": "deluge", "label": "Deluge"},
    "transmission":{"category": "downloader", "default_port": 9091, "api_ver": "trans", "label": "Transmission"},
}


class WireRequest(BaseModel):
    media_type: str               # "jellyfin", "emby", or "plex"
    media_host: str
    media_port: int
    media_token: str
    use_ssl: bool = False
    arr_ids: List[str]            # List of container names to wire
    update_library: bool = True
    notify: bool = True


class ManualService(BaseModel):
    name: str
    service_type: str
    url: str
    api_key: str = ""


def load_state() -> Dict[str, Any]:
    if STATE_FILE.exists():
        try:
            return json.loads(STATE_FILE.read_text())
        except Exception:
            pass
    return {"manual_services": [], "media_tokens": {}}


def save_state(state: Dict[str, Any]) -> None:
    STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
    STATE_FILE.write_text(json.dumps(state, indent=2))


def match_service_type(name: str, image: str) -> Optional[str]:
    haystack = f"{name} {image}".lower()
    for key in SERVICE_CATALOG:
        if key in haystack:
            return key
    return None


def map_host_path_to_container(host_path: str) -> Optional[Path]:
    """Translate /DATA/AppData/... on ZimaOS host to /host_appdata/... inside this container."""
    if not host_path:
        return None
    norm_prefix = HOST_APPDATA_PATH.rstrip("/")
    if host_path.startswith(norm_prefix):
        rel = host_path[len(norm_prefix):].lstrip("/")
        candidate = CONTAINER_APPDATA / rel
        if candidate.exists():
            return candidate
    return None


def extract_api_key_from_mounts(service_type: str, mounts: List[Dict[str, str]]) -> Dict[str, Any]:
    """Read config files from mounted /DATA/AppData directories in read-only mode."""
    extracted: Dict[str, Any] = {"api_key": "", "url_base": "", "config_source": None}
    for m in mounts:
        local_dir = map_host_path_to_container(m.get("source", ""))
        if not local_dir or not local_dir.is_dir():
            continue

        # Standard *arr config.xml
        if service_type in {"sonarr", "radarr", "lidarr", "readarr", "prowlarr"}:
            cfg = local_dir / "config.xml"
            if cfg.exists():
                try:
                    root = ET.parse(cfg).getroot()
                    key = root.findtext("ApiKey", "").strip()
                    url_base = root.findtext("UrlBase", "").strip()
                    if key:
                        extracted.update({"api_key": key, "url_base": url_base, "config_source": str(cfg)})
                        return extracted
                except Exception:
                    pass

        # Bazarr config.yaml / config.ini
        elif service_type == "bazarr":
            for fname in ["config/config.yaml", "config.yaml"]:
                cfg = local_dir / fname
                if cfg.exists():
                    try:
                        data = yaml.safe_load(cfg.read_text()) or {}
                        key = data.get("auth", {}).get("apikey", "")
                        if key:
                            extracted.update({"api_key": key, "config_source": str(cfg)})
                            return extracted
                    except Exception:
                        pass

        # Plex Preferences.xml
        elif service_type == "plex":
            for candidate in local_dir.rglob("Preferences.xml"):
                try:
                    root = ET.parse(candidate).getroot()
                    token = root.attrib.get("PlexOnlineToken", "")
                    if token:
                        extracted.update({"api_key": token, "config_source": str(candidate)})
                        return extracted
                except Exception:
                    pass

        # Jellyseerr / Overseerr settings.json
        elif service_type in {"jellyseerr", "overseerr"}:
            cfg = local_dir / "settings.json"
            if cfg.exists():
                try:
                    data = json.loads(cfg.read_text())
                    key = data.get("main", {}).get("apiKey", "")
                    if key:
                        extracted.update({"api_key": key, "config_source": str(cfg)})
                        return extracted
                except Exception:
                    pass

    return extracted


async def inspect_arr_connections(url: str, api_key: str, api_ver: str) -> Dict[str, Any]:
    """Query a running *arr instance to import existing notifications, downloaders, and root folders."""
    result = {"online": False, "latency_ms": None, "version": None, "notifications": [], "download_clients": [], "root_folders": []}
    if not api_key:
        return result

    headers = {"X-Api-Key": api_key}
    start = time.perf_counter()
    async with httpx.AsyncClient(timeout=4.0, verify=False) as client:
        try:
            r = await client.get(f"{url}/api/{api_ver}/system/status", headers=headers)
            result["latency_ms"] = round((time.perf_counter() - start) * 1000)
            if r.status_code == 200:
                result["online"] = True
                result["version"] = r.json().get("version")
            else:
                return result

            # Existing media server & notification connections
            notif = await client.get(f"{url}/api/{api_ver}/notification", headers=headers)
            if notif.status_code == 200:
                for n in notif.json():
                    result["notifications"].append({
                        "id": n.get("id"),
                        "name": n.get("name"),
                        "implementation": n.get("implementation"),
                        "onDownload": n.get("onDownload", False),
                    })

            # Existing download clients
            dl = await client.get(f"{url}/api/{api_ver}/downloadclient", headers=headers)
            if dl.status_code == 200:
                for d in dl.json():
                    result["download_clients"].append({
                        "name": d.get("name"),
                        "implementation": d.get("implementation"),
                        "enable": d.get("enable", False),
                    })

            # Root folders (not present on Prowlarr)
            if api_ver == "v3":
                rf = await client.get(f"{url}/api/{api_ver}/rootfolder", headers=headers)
                if rf.status_code == 200:
                    result["root_folders"] = [f.get("path") for f in rf.json()]
        except Exception:
            pass
    return result


async def ping_media_server(url: str, service_type: str) -> Dict[str, Any]:
    start = time.perf_counter()
    endpoint = f"{url}/System/Info/Public" if service_type in {"jellyfin", "emby"} else f"{url}/identity"
    async with httpx.AsyncClient(timeout=3.0, verify=False) as client:
        try:
            r = await client.get(endpoint)
            ms = round((time.perf_counter() - start) * 1000)
            if r.status_code < 500:
                version = None
                if service_type in {"jellyfin", "emby"} and r.status_code == 200:
                    version = r.json().get("Version")
                return {"online": True, "latency_ms": ms, "version": version}
        except Exception:
            pass
    return {"online": False, "latency_ms": None, "version": None}


def audit_paths(services: List[Dict[str, Any]]) -> List[Dict[str, str]]:
    """Audit Docker volume mounts across downloaders, *arr apps, and media servers for hardlink compatibility."""
    issues = []
    media_mounts = {}

    for svc in services:
        non_config = [
            m for m in svc.get("mounts", [])
            if not m["destination"].startswith("/config")
            and "appdata" not in m["source"].lower()
            and not m["destination"].startswith("/etc")
        ]
        media_mounts[svc["name"]] = non_config

    arr_svcs = [s for s in services if s["category"] == "arr" and s["type"] not in {"prowlarr", "bazarr"}]
    dl_svcs = [s for s in services if s["category"] == "downloader"]

    for arr in arr_svcs:
        arr_dests = {m["destination"] for m in media_mounts.get(arr["name"], [])}
        arr_sources = {m["source"] for m in media_mounts.get(arr["name"], [])}
        for dl in dl_svcs:
            dl_dests = {m["destination"] for m in media_mounts.get(dl["name"], [])}
            dl_sources = {m["source"] for m in media_mounts.get(dl["name"], [])}
            if arr_dests and dl_dests and not (arr_dests & dl_dests):
                issues.append({
                    "severity": "warning",
                    "pair": f"{arr['name']} <-> {dl['name']}",
                    "message": (
                        f"Container paths do not match ({', '.join(arr_dests)} vs {', '.join(dl_dests)}). "
                        "Use one shared root mount like /DATA/Media:/data on both containers for instant hardlinks."
                    ),
                })
            elif arr_sources and dl_sources and not (arr_sources & dl_sources):
                issues.append({
                    "severity": "info",
                    "pair": f"{arr['name']} <-> {dl['name']}",
                    "message": (
                        f"Host paths live on different directories ({', '.join(arr_sources)} vs {', '.join(dl_sources)}). "
                        "If these are separate filesystems, imports will copy instead of hardlinking."
                    ),
                })

    if not issues and arr_svcs:
        issues.append({
            "severity": "ok",
            "pair": "Stack Volumes",
            "message": "No obvious container mount mismatches detected across your discovered *arr and downloader containers.",
        })
    return issues


async def discover_stack() -> Dict[str, Any]:
    services: List[Dict[str, Any]] = []
    docker_ok = False
    docker_error = None

    try:
        client = docker.from_env()
        containers = client.containers.list(all=True)
        docker_ok = True

        for c in containers:
            image_tag = c.image.tags[0] if c.image.tags else str(c.image.id[:12])
            stype = match_service_type(c.name, image_tag)
            if not stype:
                continue

            meta = SERVICE_CATALOG[stype]
            ports = c.attrs.get("NetworkSettings", {}).get("Ports") or {}
            host_port = meta["default_port"]
            for container_port, bindings in ports.items():
                if bindings and bindings[0].get("HostPort"):
                    host_port = int(bindings[0]["HostPort"])
                    break

            mounts = [
                {"source": m.get("Source", ""), "destination": m.get("Destination", "")}
                for m in c.attrs.get("Mounts", [])
            ]
            networks = list((c.attrs.get("NetworkSettings", {}).get("Networks") or {}).keys())
            extracted = extract_api_key_from_mounts(stype, mounts)

            url_base = extracted["url_base"].strip("/")
            base_url = f"http://{HOST_IP}:{host_port}" + (f"/{url_base}" if url_base else "")

            svc = {
                "name": c.name,
                "type": stype,
                "label": meta["label"],
                "category": meta["category"],
                "status": c.status,
                "image": image_tag,
                "host": HOST_IP,
                "port": host_port,
                "url": base_url,
                "networks": networks,
                "mounts": mounts,
                "api_key": extracted["api_key"],
                "api_key_detected": bool(extracted["api_key"]),
                "config_source": extracted["config_source"],
                "live": {},
            }

            if c.status == "running":
                if meta["category"] == "arr" and stype in {"sonarr", "radarr", "lidarr", "readarr", "prowlarr"}:
                    svc["live"] = await inspect_arr_connections(base_url, svc["api_key"], meta["api_ver"])
                elif meta["category"] == "media":
                    svc["live"] = await ping_media_server(base_url, stype)

            services.append(svc)
    except Exception as exc:
        docker_error = str(exc)

    state = load_state()
    return {
        "docker_ok": docker_ok,
        "docker_error": docker_error,
        "host_ip": HOST_IP,
        "appdata_mounted": CONTAINER_APPDATA.exists(),
        "services": services,
        "manual_services": state.get("manual_services", []),
        "path_audit": audit_paths(services),
    }


@app.get("/", response_class=HTMLResponse)
async def index(request: Request):
    return templates.TemplateResponse("index.html", {"request": request, "host_ip": HOST_IP})


@app.get("/api/discover")
async def api_discover():
    return JSONResponse(await discover_stack())


@app.post("/api/wire")
async def api_wire(req: WireRequest):
    """Push Jellyfin, Emby, or Plex library-update notifications to selected *arr apps."""
    stack = await discover_stack()
    svc_map = {s["name"]: s for s in stack["services"]}
    results = []

    for arr_name in req.arr_ids:
        svc = svc_map.get(arr_name)
        if not svc:
            results.append({"arr": arr_name, "ok": False, "detail": "Container not found"})
            continue
        if not svc.get("api_key"):
            results.append({"arr": arr_name, "ok": False, "detail": "API key not detected—verify /DATA/AppData mount"})
            continue

        api_ver = SERVICE_CATALOG[svc["type"]]["api_ver"]
        headers = {"X-Api-Key": svc["api_key"], "Content-Type": "application/json"}

        if req.media_type in {"jellyfin", "emby"}:
            payload = {
                "onGrab": False,
                "onDownload": True,
                "onUpgrade": True,
                "onRename": True,
                "onDelete": True,
                "name": f"JFeer - {req.media_type.capitalize()}",
                "implementation": "MediaBrowser",
                "configContract": "MediaBrowserSettings",
                "fields": [
                    {"name": "host", "value": req.media_host},
                    {"name": "port", "value": req.media_port},
                    {"name": "useSsl", "value": req.use_ssl},
                    {"name": "apiKey", "value": req.media_token},
                    {"name": "notify", "value": req.notify},
                    {"name": "updateLibrary", "value": req.update_library},
                ],
            }
        elif req.media_type == "plex":
            payload = {
                "onGrab": False,
                "onDownload": True,
                "onUpgrade": True,
                "onRename": True,
                "onDelete": True,
                "name": "JFeer - Plex",
                "implementation": "PlexServer",
                "configContract": "PlexServerSettings",
                "fields": [
                    {"name": "host", "value": req.media_host},
                    {"name": "port", "value": req.media_port},
                    {"name": "useSsl", "value": req.use_ssl},
                    {"name": "authToken", "value": req.media_token},
                    {"name": "updateLibrary", "value": req.update_library},
                ],
            }
        else:
            raise HTTPException(status_code=400, detail="Unsupported media_type")

        async with httpx.AsyncClient(timeout=6.0, verify=False) as client:
            try:
                # Test first, then save
                test_resp = await client.post(
                    f"{svc['url']}/api/{api_ver}/notification/test",
                    headers=headers,
                    json=payload,
                )
                if test_resp.status_code >= 400:
                    results.append({"arr": arr_name, "ok": False, "detail": f"Test failed ({test_resp.status_code}): {test_resp.text[:160]}"})
                    continue

                save_resp = await client.post(
                    f"{svc['url']}/api/{api_ver}/notification",
                    headers=headers,
                    json=payload,
                )
                if save_resp.status_code in (200, 201):
                    results.append({"arr": arr_name, "ok": True, "detail": f"Connected to {req.media_type.capitalize()} successfully"})
                else:
                    results.append({"arr": arr_name, "ok": False, "detail": f"Save failed ({save_resp.status_code}): {save_resp.text[:160]}"})
            except Exception as exc:
                results.append({"arr": arr_name, "ok": False, "detail": str(exc)})

    return {"results": results}


@app.post("/api/manual")
async def add_manual_service(svc: ManualService):
    state = load_state()
    state["manual_services"].append(svc.model_dump())
    save_state(state)
    return {"ok": True}