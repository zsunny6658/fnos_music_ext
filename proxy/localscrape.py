"""本地音乐刮削器（按飞牛音乐刮削格式）。

识别飞牛音乐已刮削的本地文件，对未刮削的按飞牛音乐刮削格式补全。

飞牛音乐刮削格式（与 fnmusic-ext 落盘刮削同款，飞牛扫描器 dhowden/tag 识别）：
  1. 音频标签：mutagen 写 title/artist/album（飞牛扫描后用标签而非文件名显示）
  2. 内嵌封面：MP3 APIC / MP4 covr / FLAC Picture / OGG METADATA_BLOCK_PICTURE
     —— 飞牛扫描器只认内嵌图，不读外置 cover.jpg（app.py 291/3047 行注释）
  3. 歌词：同名 .lrc 侧车（已有则保留；本模块不抓新歌词——无 key 元数据源）

"已刮削"判定（与飞牛音乐视角一致）：
  文件已有内嵌封面 且 title/artist 标签完整 → 已刮削，跳过。

元数据源：MusicBrainz 录音搜索（免费无 key）+ Cover Art Archive 封面。
网络走家庭代理（192.168.31.150:7893，可被 FNMUSIC_SCRAPE_PROXY 覆盖）。
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import os
import re
import threading
import time
from typing import Any, Callable

import httpx

_MB_BASE = "https://musicbrainz.org/ws/2"
_CAA_BASE = "https://coverartarchive.org"
_USER_AGENT = "fnmusic-ext-localscrape/1.0 (local music scraper)"
_PROXY = (
    os.environ.get("FNMUSIC_SCRAPE_PROXY")
    or os.environ.get("HTTPS_PROXY")
    or os.environ.get("HTTP_PROXY")
    or "http://192.168.31.150:7893"
)
_AUDIO_EXTS = {".mp3", ".flac", ".m4a", ".ogg", ".opus", ".wav", ".aac", ".ape", ".wma"}
_MB_RATE = 1.1  # MusicBrainz 官方限速 ~1 req/s
_NEXT_MB = 0.0
_MB_LOCK = threading.Lock()


def _make_client(**kwargs) -> httpx.AsyncClient:
    """兼容 httpx 新旧版代理参数：0.26+ 用 proxy=，旧版用 proxies= dict。"""
    base = dict(timeout=12.0, follow_redirects=True, headers={"User-Agent": _USER_AGENT})
    base.update(kwargs)
    try:
        return httpx.AsyncClient(proxy=_PROXY, **base)
    except TypeError:
        return httpx.AsyncClient(
            proxies={"http://": _PROXY, "https://": _PROXY}, **base
        )


# --------------------------------------------------------------------------
# 文件扫描与"已刮削"判定
# --------------------------------------------------------------------------
def scan_library(root: str) -> tuple[list[str], list[str]]:
    """递归扫描音频文件，返回 (已刮削列表, 未刮削列表)。

    "已刮削"判定：内嵌封面存在 且 title/artist/album 标签完整（与飞牛音乐
    扫描入库后显示封面+标签的视角一致）。
    """
    all_files: list[str] = []
    for dirpath, _dirs, names in os.walk(root):
        for name in names:
            if os.path.splitext(name)[1].lower() in _AUDIO_EXTS:
                all_files.append(os.path.join(dirpath, name))
    scraped: list[str] = []
    unscraped: list[str] = []
    for path in all_files:
        (scraped if is_scraped(path) else unscraped).append(path)
    return scraped, unscraped


def is_scraped(path: str) -> bool:
    """判定文件是否已被飞牛音乐刮削：内嵌封面存在 且 title/artist 非空。"""
    title, artist, _album = read_tag(path)
    if not title or not artist:
        return False
    return has_embedded_cover(path)


def read_tag(path: str) -> tuple[str, str, str]:
    """读 title/artist/album。easy 模式优先；easy 读不到（WAV 等）回退 raw ID3。"""
    try:
        from mutagen import File as MutagenFile

        audio = MutagenFile(path, easy=True)
        if audio is not None and getattr(audio, "tags", None) is not None:
            t = audio.tags.get("title")
            a = audio.tags.get("artist")
            al = audio.tags.get("album")
            if t or a or al:
                return (
                    str(t[0]) if t else "",
                    str(a[0]) if a else "",
                    str(al[0]) if al else "",
                )
        # easy 读不到：raw ID3 回退（WAV/其他 ID3 容器）
        raw = MutagenFile(path)
        if raw is not None and getattr(raw, "tags", None) is not None and hasattr(raw.tags, "getall"):

            def g(k: str) -> str:
                frames = raw.tags.getall(k)
                return str(frames[0]) if frames else ""

            t2, a2, al2 = g("TIT2"), g("TPE1"), g("TALB")
            if t2 or a2 or al2:
                return t2, a2, al2
        return "", "", ""
    except Exception:
        return "", "", ""


def has_embedded_cover(path: str) -> bool:
    """文件是否已有内嵌封面（飞牛扫描器显示封面的唯一途径）。"""
    try:
        from mutagen import File as MutagenFile

        mf = MutagenFile(path)
        tags = getattr(mf, "tags", None)
        if tags is None:
            return False
        if hasattr(tags, "pictures"):  # FLAC/APE
            return bool(tags.pictures)
        if hasattr(tags, "getall"):  # ID3
            return bool(tags.getall("APIC"))
        return bool(tags.get("covr") or tags.get("METADATA_BLOCK_PICTURE"))  # MP4/OGG
    except Exception:
        return False


# --------------------------------------------------------------------------
# 写入（飞牛音乐刮削格式）
# --------------------------------------------------------------------------
def write_audio_tags(path: str, title: str = "", artist: str = "", album: str = "") -> None:
    """写入 title/artist/album，飞牛扫描后用标签而不是文件名显示。
    easy 模式优先；easy 写失败（WAV 等无 easy 支持）回退 raw ID3。"""
    if not title and not artist:
        return
    try:
        from mutagen import File as MutagenFile

        audio = MutagenFile(path, easy=True)
        if audio is not None:
            if getattr(audio, "tags", None) is None:
                try:
                    audio.add_tags()
                except Exception:
                    pass
            if title:
                audio["title"] = title
            if artist:
                audio["artist"] = artist
            if album:
                audio["album"] = album
            audio.save()
            return
    except Exception:
        pass  # easy 写失败（WAV Frame 校验）→ raw ID3 回退
    try:
        from mutagen import File as MutagenFile
        from mutagen.id3 import TALB, TIT2, TPE1

        raw = MutagenFile(path)
        cls = raw.__class__.__name__ if raw is not None else ""
        if cls in ("MP3", "WAVE"):
            tags = getattr(raw, "tags", None)
            if tags is None:
                try:
                    raw.add_tags()
                    tags = getattr(raw, "tags", None)
                except Exception:
                    pass
            if tags is None:
                return
            if title:
                tags.add(TIT2(encoding=3, text=[title]))
            if artist:
                tags.add(TPE1(encoding=3, text=[artist]))
            if album:
                tags.add(TALB(encoding=3, text=[album]))
            raw.save()
    except Exception as e:
        import logging

        logging.getLogger("localscrape").warning(
            "Failed to write audio tags for %s: %s", path, e
        )


def embed_audio_cover(path: str, data: bytes, mime: str) -> bool:
    """把封面字节内嵌进音频文件（MP3 APIC / MP4 covr / FLAC Picture / OGG）。

    飞牛扫描器（dhowden/tag）只认内嵌图；文件已有内嵌图则跳过；
    不支持的格式（wav 等）返回 False。
    """
    try:
        import base64

        from mutagen import File as MutagenFile
        from mutagen.flac import Picture
        from mutagen.id3 import APIC, ID3
        from mutagen.mp4 import MP4Cover

        audio = MutagenFile(path)
        if audio is None or has_embedded_cover(path):
            return False
        cls = audio.__class__.__name__
        if cls == "MP3":
            try:
                id3 = ID3(path)
            except Exception:
                id3 = ID3()
            id3.delall("APIC")
            id3.add(APIC(encoding=3, mime=mime, type=3, desc="Cover", data=data))
            id3.save(path, v2_version=3)
            return True
        if getattr(audio, "tags", None) is None:
            try:
                audio.add_tags()
            except Exception:
                return False
        if cls == "MP4":
            if mime not in ("image/jpeg", "image/png"):
                return False
            fmt = MP4Cover.FORMAT_PNG if mime == "image/png" else MP4Cover.FORMAT_JPEG
            audio["covr"] = [MP4Cover(data, imageformat=fmt)]
            audio.save()
            return True
        if cls == "FLAC":
            pic = Picture()
            pic.type = 3
            pic.mime = mime
            pic.desc = "Cover"
            pic.data = data
            audio.add_picture(pic)
            audio.save()
            return True
        if cls in ("OggVorbis", "OggOpus", "OggSpeex"):
            pic = Picture()
            pic.type = 3
            pic.mime = mime
            pic.desc = "Cover"
            pic.data = data
            audio["METADATA_BLOCK_PICTURE"] = [base64.b64encode(pic.write()).decode("ascii")]
            audio.save()
            return True
        if cls == "WAVE":  # WAV 用 RIFF 内 id3 chunk：走 raw 对象 tags 保存
            tags = getattr(audio, "tags", None)
            if tags is None:
                try:
                    audio.add_tags()
                    tags = getattr(audio, "tags", None)
                except Exception:
                    pass
            if tags is None:
                return False
            tags.delall("APIC")
            tags.add(APIC(encoding=3, mime=mime, type=3, desc="Cover", data=data))
            audio.save()
            return True
        return False
    except Exception:
        return False


# --------------------------------------------------------------------------
# 元数据源：MusicBrainz + Cover Art Archive
# --------------------------------------------------------------------------
async def _mb_get(client: httpx.AsyncClient, url: str, params: dict | None = None) -> dict:
    """MusicBrainz 限速请求。"""
    global _NEXT_MB
    with _MB_LOCK:
        await asyncio.sleep(max(0, _NEXT_MB - time.monotonic()))
        _NEXT_MB = time.monotonic() + _MB_RATE
    try:
        async with client.stream("GET", url, params=params) as response:
            response.raise_for_status()
            body = bytearray()
            async for chunk in response.aiter_bytes():
                body.extend(chunk)
                if len(body) > 1024 * 1024:
                    return {}
        result = json.loads(body)
        return result if isinstance(result, dict) else {}
    except Exception:
        return {}


async def fetch_cover(client: httpx.AsyncClient, release_mbid: str) -> "tuple[bytes, str] | None":
    """Cover Art Archive 取 release 封面（front-250 缩略图）。"""
    try:
        async with client.stream(
            "GET", f"{_CAA_BASE}/release/{release_mbid}/front-250",
            follow_redirects=True,
        ) as response:
            if response.status_code != 200:
                return None
            data = await response.aread()
            if len(data) > 5 * 1024 * 1024:
                return None
            mime = response.headers.get("content-type", "image/jpeg").split(";")[0]
            if not mime.startswith("image/"):
                mime = "image/jpeg"
            return data, mime
    except Exception:
        return None


# 现场/精选/合集 release 关键词（无 album 限定时的启发式排除）
_LIVE_HINTS = ("live", "演唱會", "演唱会", "concert", "精選", "精选", "greatest",
               "best of", "原聲帶", "原声带", "ost", "sacd", "珍藏", "紀念", "纪念")


def guess_album(path: str) -> str | None:
    """从父目录名猜专辑（曲库常按 歌手/专辑/歌名 组织）。"""
    parent = os.path.basename(os.path.dirname(os.path.abspath(path)))
    parent = parent.strip()
    if not parent:
        return None
    skip = {"音乐", "音樂", "music", "歌曲", "songs", "download", "下載", "下载", "无损", "無損"}
    if parent.lower() in skip:
        return None
    return parent


def _pick_release(recs: list, album: str | None = None) -> dict | None:
    """从 recording 搜索结果选最优 release。
    album 给定时 MB 查询已限定（繁简由 MB 索引处理），Python 侧取最早 date；
    无 album 时排除现场/精选/合集 release，取最早 date（原版）。"""
    for rec in recs:
        rels = sorted(rec.get("releases") or [], key=lambda r: r.get("date") or "9999")
        if not rels:
            continue
        if album:
            rel = rels[0]
        else:
            rels = [r for r in rels if not any(h in (r.get("title") or "").lower() for h in _LIVE_HINTS)]
            if not rels:
                continue
            rel = rels[0]
        return {
            "title": str(rec.get("title") or ""),
            "album": str(rel.get("title") or ""),
            "rel_mbid": str(rel.get("id") or ""),
        }
    return None


async def fetch_metadata(
    client: httpx.AsyncClient, title: str, artist: str, album: str | None = None
) -> dict | None:
    """元数据查询：recording 搜索（artist 限定 + 可选 release 限定）优先，
    release 单字段搜索（校验 artist）回退。"""
    # 1) recording 搜索（inc=releases 带 release 列表；album 时 release 限定）
    q = f'recording:"{title}" AND artist:"{artist}"'
    if album:
        q += f' AND release:"{album}"'
    data = await _mb_get(
        client, f"{_MB_BASE}/recording",
        {"query": q, "fmt": "json", "limit": "10", "inc": "releases"},
    )
    recs = data.get("recordings", [])
    if album and not _pick_release(recs, album):
        # 繁简/别名未命中：回退纯 artist 限定（启发式排除现场版）
        data = await _mb_get(
            client, f"{_MB_BASE}/recording",
            {"query": f'recording:"{title}" AND artist:"{artist}"',
             "fmt": "json", "limit": "10", "inc": "releases"},
        )
        recs = data.get("recordings", [])
    pick = _pick_release(recs, album)
    if pick:
        cover = await fetch_cover(client, pick["rel_mbid"]) if pick["rel_mbid"] else None
        return {
            "title": pick["title"] or title,
            "artist": artist,
            "album": pick["album"],
            "cover": cover,
        }
    # 2) release 单字段回退（校验 artist-credit 避免同名不同歌手）
    data = await _mb_get(
        client, f"{_MB_BASE}/release",
        {"query": f'release:"{title}"', "fmt": "json", "limit": "10"},
    )
    for rel in data.get("releases", []):
        ac = " ".join(a.get("artist", {}).get("name", "")
                      for a in (rel.get("artist-credit") or []))
        if artist and artist in ac:
            rel_mbid = str(rel.get("id") or "")
            cover = await fetch_cover(client, rel_mbid) if rel_mbid else None
            return {
                "title": title,
                "artist": artist,
                "album": str(rel.get("title") or ""),
                "cover": cover,
            }
    return None


def guess_title_artist(path: str) -> tuple[str, str]:
    """无标签时从文件名猜 title/artist（'歌手 - 歌名' 或 '歌名'）。"""
    stem = os.path.splitext(os.path.basename(path))[0]
    if " - " in stem:
        a, t = stem.split(" - ", 1)
        return t.strip(), a.strip()
    return stem, ""


# --------------------------------------------------------------------------
# 刮削入口
# --------------------------------------------------------------------------
async def scrape_one(
    path: str, client: httpx.AsyncClient, album: str | None = None
) -> dict:
    """刮削单个文件。返回状态：scraped / already / skip。"""
    if is_scraped(path):
        return {"path": path, "status": "already"}
    title, artist, alb = read_tag(path)
    if not title or not artist:
        guess_title, guess_artist = guess_title_artist(path)
        if not title:
            title = guess_title
        if not artist:
            artist = guess_artist
    if not title:
        return {"path": path, "status": "skip", "reason": "no title"}
    # album：请求体覆盖 > 已有 tag > 父目录名
    album = album or alb or guess_album(path)
    meta = await fetch_metadata(client, title, artist, album)
    if not meta:
        return {"path": path, "status": "skip", "reason": "not found"}
    write_audio_tags(path, meta["title"], meta["artist"], meta["album"])
    cover = meta.get("cover")
    if cover:
        embed_audio_cover(path, cover[0], cover[1])
    return {
        "path": path,
        "status": "scraped",
        "title": meta["title"],
        "artist": meta["artist"],
        "album": meta["album"],
        "cover": bool(cover),
    }


async def scrape_library(
    root: str,
    *,
    album: str | None = None,
    limit: int = 0,
    progress: "Callable[[int, int], None] | None" = None,
) -> dict:
    """批量刮削曲库。limit>0 时最多刮 limit 个未刮削文件。"""
    scraped, unscraped = scan_library(root)
    if limit > 0:
        unscraped = unscraped[:limit]
    client = _make_client()
    results: list[dict] = []
    try:
        total = len(unscraped)
        for i, path in enumerate(unscraped, 1):
            results.append(await scrape_one(path, client, album))
            if progress:
                with contextlib.suppress(Exception):
                    progress(i, total)
    finally:
        await client.aclose()
    done = sum(1 for r in results if r.get("status") == "scraped")
    return {
        "root": root,
        "scanned": len(scraped) + len(unscraped),
        "already_scraped": len(scraped),
        "attempted": len(unscraped),
        "scraped": done,
        "failed": len(unscraped) - done,
        "results": results,
    }
