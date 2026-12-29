#!/usr/bin/env python3
"""
Irisoptic IPTV Aggregator, Cleaner, EPG Aligner & Smart Liveness Prober.
Outputs:
  - output/ipv4.m3u   (IPv4-only clean playlist, recommended for mobile/emulator/broadband without IPv6)
  - output/ipv6.m3u   (IPv6-only clean playlist)
  - output/all.m3u    (Dual-stack playlist, IPv4 preferred then IPv6)
  - output/stats.json (Run telemetry)
"""

from __future__ import annotations

import asyncio
import gzip
import ipaddress
import json
import os
import re
import time
import unicodedata
import urllib.parse
import xml.etree.ElementTree as ET
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import aiohttp

ROOT = Path(__file__).resolve().parents[1]
CONFIG_PATH = ROOT / "config" / "sources.json"
OUT_DIR = ROOT / "output"

UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Irisoptic-IPTV-Builder/1.0"

ATTR_RE = re.compile(r'([\w-]+)\s*=\s*(?:"([^"]*)"|([^\s",]+))')
DIRTY_RE = re.compile(
    r"[\u2600-\u27BF\U0001F300-\U0001FAFF\uFE00-\uFE0F\u200B-\u200D\uFEFF☘📡♥❤📺🔥⭐★☆🎬🎥⚽🏆💎✨🎉🚀📌🔴🟢🟡🔵⚪⚫▶►▸•·｜¦]+"
)
QUALITY_SUFFIX_RE = re.compile(
    r"(?:[\s\-_/]*(?:\[[^\]]*\]|\([^)]*\)|（[^）]*）|【[^】]*】|\b(?:1080p|720p|2160p|4320p|fhd|uhd|hd|sd|50fps|60fps|25fps|hevc|h\.?265|h\.?264|ipv4|ipv6|backup|bak)\b|高清|超清|标清|蓝光|备用|备线))+$",
    re.IGNORECASE,
)

CN_NUM_MAP = [
    ("十七", 17), ("十六", 16), ("十五", 15), ("十四", 14), ("十三", 13),
    ("十二", 12), ("十一", 11), ("十", 10), ("九", 9), ("八", 8),
    ("七", 7), ("六", 6), ("五", 5), ("四", 4), ("三", 3), ("二", 2), ("一", 1),
]

CCTV_NAMES = {
    1: "CCTV-1 综合", 2: "CCTV-2 财经", 3: "CCTV-3 综艺", 4: "CCTV-4 中文国际",
    5: "CCTV-5 体育", 6: "CCTV-6 电影", 7: "CCTV-7 国防军事", 8: "CCTV-8 电视剧",
    9: "CCTV-9 纪录", 10: "CCTV-10 科教", 11: "CCTV-11 戏曲", 12: "CCTV-12 社会与法",
    13: "CCTV-13 新闻", 14: "CCTV-14 少儿", 15: "CCTV-15 音乐", 16: "CCTV-16 奥林匹克",
    17: "CCTV-17 农业农村",
}

SATELLITE_ALIASES: List[Tuple[List[str], str, str]] = [
    (["湖南卫视", "芒果卫视"], "湖南卫视", "卫视频道"),
    (["浙江卫视"], "浙江卫视", "卫视频道"),
    (["江苏卫视"], "江苏卫视", "卫视频道"),
    (["东方卫视"], "东方卫视", "卫视频道"),
    (["北京卫视"], "北京卫视", "卫视频道"),
    (["广东卫视"], "广东卫视", "卫视频道"),
    (["深圳卫视"], "深圳卫视", "卫视频道"),
    (["安徽卫视"], "安徽卫视", "卫视频道"),
    (["山东卫视"], "山东卫视", "卫视频道"),
    (["天津卫视"], "天津卫视", "卫视频道"),
    (["湖北卫视"], "湖北卫视", "卫视频道"),
    (["四川卫视"], "四川卫视", "卫视频道"),
    (["重庆卫视"], "重庆卫视", "卫视频道"),
    (["辽宁卫视"], "辽宁卫视", "卫视频道"),
    (["黑龙江卫视"], "黑龙江卫视", "卫视频道"),
    (["吉林卫视"], "吉林卫视", "卫视频道"),
    (["河北卫视"], "河北卫视", "卫视频道"),
    (["河南卫视"], "河南卫视", "卫视频道"),
    (["陕西卫视"], "陕西卫视", "卫视频道"),
    (["山西卫视"], "山西卫视", "卫视频道"),
    (["江西卫视"], "江西卫视", "卫视频道"),
    (["东南卫视", "福建卫视"], "东南卫视", "卫视频道"),
    (["广西卫视"], "广西卫视", "卫视频道"),
    (["云南卫视"], "云南卫视", "卫视频道"),
    (["贵州卫视"], "贵州卫视", "卫视频道"),
    (["海南卫视", "旅游卫视"], "海南卫视", "卫视频道"),
    (["内蒙古卫视"], "内蒙古卫视", "卫视频道"),
    (["新疆卫视"], "新疆卫视", "卫视频道"),
    (["西藏卫视"], "西藏卫视", "卫视频道"),
    (["宁夏卫视"], "宁夏卫视", "卫视频道"),
    (["青海卫视"], "青海卫视", "卫视频道"),
    (["甘肃卫视"], "甘肃卫视", "卫视频道"),
    (["兵团卫视"], "兵团卫视", "卫视频道"),
    (["厦门卫视"], "厦门卫视", "卫视频道"),
    (["三沙卫视"], "三沙卫视", "卫视频道"),
    (["大湾区卫视", "南方卫视"], "大湾区卫视", "卫视频道"),
    (["凤凰中文", "凤凰卫视中文台", "凤凰卫视中文"], "凤凰中文", "港澳台"),
    (["凤凰资讯", "凤凰卫视资讯台", "凤凰卫视资讯"], "凤凰资讯", "港澳台"),
    (["凤凰香港", "凤凰卫视香港台"], "凤凰香港", "港澳台"),
    (["翡翠台", "TVB翡翠台"], "翡翠台", "港澳台"),
    (["明珠台", "TVB明珠台"], "明珠台", "港澳台"),
]

GROUP_ORDER = ["央视频道", "卫视频道", "数字与影剧", "体育赛事", "少儿动漫", "港澳台", "地方频道", "其他频道"]


@dataclass
class RawEntry:
    name: str
    group: str
    url: str
    source_name: str
    source_priority: int
    trusted_cn: bool
    tvg_id: str = ""
    tvg_name: str = ""
    tvg_logo: str = ""
    catchup: str = ""
    catchup_source: str = ""
    catchup_days: str = ""
    headers: Dict[str, str] = field(default_factory=dict)
    ip_stack: str = "ipv4"
    probe_ok: Optional[bool] = None
    latency_ms: float = 99999.0


def compact_key(text: str) -> str:
    s = unicodedata.normalize("NFKC", text or "")
    s = DIRTY_RE.sub("", s)
    return re.sub(r"[\s\-_‐‑–—－.·/\\\[\]()（）【】「」]+", "", s).lower()


def clean_display_name(raw: str) -> str:
    s = unicodedata.normalize("NFKC", raw or "").strip()
    s = DIRTY_RE.sub(" ", s)
    s = re.sub(r"\s+", " ", s).strip()
    prev = None
    while prev != s:
        prev = s
        candidate = QUALITY_SUFFIX_RE.sub("", s).strip(" -_/")
        if candidate and not (s.lower().endswith("4k") and candidate.lower().endswith("cctv")):
            s = candidate
    return s or raw.strip()


def normalize_cctv(raw: str) -> Optional[Tuple[str, str, str, int]]:
    """Returns (canonical_key, display_name, logo_key, sort_order) if CCTV."""
    c = compact_key(raw)
    rest = None
    for prefix in ("cctv", "中央电视台", "中央台", "中央", "央视"):
        if c.startswith(prefix):
            rest = c[len(prefix):]
            break
    if rest is None:
        return None
    if rest.startswith("4k"):
        return ("cctv-4k", "CCTV-4K 超高清", "CCTV4K", 1040)
    if rest.startswith("8k"):
        return ("cctv-8k", "CCTV-8K 超高清", "CCTV8K", 1080)
    if rest.startswith(("5+", "5plus", "五+", "五加", "体育赛事")):
        return ("cctv-5+", "CCTV-5+ 体育赛事", "CCTV5+", 1005)
    m = re.match(r"^(\d+)", rest)
    num = int(m.group(1)) if m else None
    if num is None:
        for cn, val in CN_NUM_MAP:
            if rest.startswith(cn):
                num = val
                break
    if num is not None and 1 <= num <= 17:
        return (f"cctv-{num}", CCTV_NAMES[num], f"CCTV{num}", 1000 + num * 10)
    return None


def classify_channel(raw_name: str, raw_group: str) -> Tuple[str, str, str, str, int]:
    """Returns (canonical_key, display_name, group_name, logo_key, sort_rank)."""
    cctv = normalize_cctv(raw_name)
    if cctv:
        ckey, dname, lkey, rank = cctv
        return ckey, dname, "央视频道", lkey, rank

    cleaned = clean_display_name(raw_name)
    comp = compact_key(cleaned)
    for idx, (aliases, dname, grp) in enumerate(SATELLITE_ALIASES):
        for alias in aliases:
            ac = compact_key(alias)
            if comp == ac or comp.startswith(ac):
                return f"sat-{ac}", dname, grp, dname, 2000 + idx

    clean_grp = clean_display_name(raw_group)
    if any(k in clean_grp or k in cleaned for k in ("体育", "足球", "篮球", "高尔夫", "电竞")):
        return f"ch-{comp}", cleaned, "体育赛事", cleaned, 4000
    if any(k in clean_grp or k in cleaned for k in ("少儿", "卡通", "动漫", "动画", "炫动", "金鹰卡通")):
        return f"ch-{comp}", cleaned, "少儿动漫", cleaned, 5000
    if any(k in clean_grp or k in cleaned for k in ("港澳", "香港", "台湾", "凤凰", "TVB", "翡翠", "明珠")):
        return f"ch-{comp}", cleaned, "港澳台", cleaned, 6000
    if any(k in clean_grp or k in cleaned for k in ("电影", "剧场", "影院", "影视", "CHC", "NewTV", "iHOT", "求索", "纪实", "纪录")):
        return f"ch-{comp}", cleaned, "数字与影剧", cleaned, 3000
    if any(k in clean_grp for k in ("省", "市", "地方", "北京", "上海", "广东", "浙江", "江苏", "湖南", "四川", "湖北", "山东", "河南", "福建", "云南", "安徽", "广西", "辽宁", "吉林", "黑龙江")):
        return f"ch-{comp}", cleaned, "地方频道", cleaned, 7000
    return f"ch-{comp}", cleaned, "其他频道", cleaned, 8000


def detect_ip_stack(url: str) -> str:
    try:
        host = urllib.parse.urlsplit(url.split("|", 1)[0]).hostname or ""
        if ":" in host:
            ipaddress.IPv6Address(host)
            return "ipv6"
    except Exception:
        pass
    return "ipv4"


def parse_m3u_or_txt(text: str, source_name: str, priority: int, trusted_cn: bool, drop_groups: List[str], blacklist: List[str]) -> List[RawEntry]:
    lines = [ln.strip() for ln in text.replace("\r\n", "\n").split("\n") if ln.strip()]
    entries: List[RawEntry] = []
    if any(ln.upper().startswith("#EXTM3U") for ln in lines[:5]):
        pending_attrs: Dict[str, str] = {}
        pending_name = ""
        pending_headers: Dict[str, str] = {}
        for ln in lines:
            if ln.upper().startswith("#EXTINF:"):
                pending_attrs = {m.group(1).lower(): (m.group(2) or m.group(3) or "").strip() for m in ATTR_RE.finditer(ln)}
                pending_name = ln.rsplit(",", 1)[-1].strip() if "," in ln else ""
                pending_headers = {}
            elif ln.upper().startswith("#EXTVLCOPT:"):
                opt = ln.split(":", 1)[1]
                if "=" in opt:
                    k, v = opt.split("=", 1)
                    kl = k.strip().lower()
                    if kl == "http-user-agent":
                        pending_headers["User-Agent"] = v.strip()
                    elif kl in ("http-referrer", "http-referer"):
                        pending_headers["Referer"] = v.strip()
            elif not ln.startswith("#") and pending_name:
                url = ln.strip()
                if is_valid_stream_url(url, blacklist):
                    grp = pending_attrs.get("group-title", "其他频道")
                    if not any(d in grp for d in drop_groups):
                        entries.append(RawEntry(
                            name=pending_name,
                            group=grp,
                            url=url,
                            source_name=source_name,
                            source_priority=priority,
                            trusted_cn=trusted_cn,
                            tvg_id=pending_attrs.get("tvg-id", ""),
                            tvg_name=pending_attrs.get("tvg-name", ""),
                            tvg_logo=pending_attrs.get("tvg-logo", ""),
                            catchup=pending_attrs.get("catchup", ""),
                            catchup_source=pending_attrs.get("catchup-source", ""),
                            catchup_days=pending_attrs.get("catchup-days", ""),
                            headers=dict(pending_headers),
                            ip_stack=detect_ip_stack(url),
                        ))
                pending_name = ""
                pending_attrs = {}
                pending_headers = {}
    else:
        current_group = "其他频道"
        for ln in lines:
            if "#genre#" in ln.lower():
                current_group = ln.split(",", 1)[0].strip() or "其他频道"
                continue
            if "," not in ln or ln.startswith("#"):
                continue
            name, urls_part = ln.split(",", 1)
            name = name.strip()
            if not name or any(d in current_group for d in drop_groups):
                continue
            for raw_url in urls_part.split("#"):
                url = raw_url.strip()
                if is_valid_stream_url(url, blacklist):
                    entries.append(RawEntry(
                        name=name,
                        group=current_group,
                        url=url,
                        source_name=source_name,
                        source_priority=priority,
                        trusted_cn=trusted_cn,
                        ip_stack=detect_ip_stack(url),
                    ))
    return entries


def is_valid_stream_url(url: str, blacklist: List[str]) -> bool:
    base = url.split("|", 1)[0].strip()
    if not base.startswith(("http://", "https://")):
        return False
    low = base.lower()
    if any(b in low for b in blacklist):
        return False
    if any(ext in low for ext in (".jpg", ".png", ".webp", ".html", ".htm", ".apk")):
        return False
    return True


async def fetch_epg_index(session: aiohttp.ClientSession, epg_url: str) -> Dict[str, str]:
    """Downloads user's live EPG XML/GZ and builds canonical_key -> exact xmltv channel id."""
    mapping: Dict[str, str] = {}
    if not epg_url:
        return mapping
    try:
        async with session.get(epg_url, timeout=aiohttp.ClientTimeout(total=25)) as resp:
            if resp.status != 200:
                return mapping
            raw = await resp.read()
        if raw[:2] == b"\x1f\x8b":
            raw = gzip.decompress(raw)
        root = ET.fromstring(raw)
        for ch in root.findall("channel"):
            cid = (ch.attrib.get("id") or "").strip()
            if not cid:
                continue
            candidates = [cid] + [(dn.text or "").strip() for dn in ch.findall("display-name") if dn.text]
            for cand in candidates:
                cctv = normalize_cctv(cand)
                if cctv:
                    mapping.setdefault(cctv[0], cid)
                ck = compact_key(clean_display_name(cand))
                if ck:
                    mapping.setdefault(ck, cid)
                    mapping.setdefault(f"ch-{ck}", cid)
                for aliases, _, _ in SATELLITE_ALIASES:
                    for alias in aliases:
                        ac = compact_key(alias)
                        if ck == ac or ck.startswith(ac):
                            mapping.setdefault(f"sat-{ac}", cid)
    except Exception as exc:
        print(f"[WARN] EPG alignment fetch failed ({epg_url}): {exc}")
    print(f"[INFO] EPG index loaded: {len(mapping)} match keys from {epg_url}")
    return mapping


async def probe_entry(session: aiohttp.ClientSession, sem: asyncio.Semaphore, entry: RawEntry, timeout_sec: float) -> None:
    target = entry.url.split("|", 1)[0].strip()
    headers = {"User-Agent": entry.headers.get("User-Agent", UA), "Range": "bytes=0-2047"}
    if "Referer" in entry.headers:
        headers["Referer"] = entry.headers["Referer"]
    async with sem:
        t0 = time.monotonic()
        try:
            async with session.get(target, headers=headers, allow_redirects=True, timeout=aiohttp.ClientTimeout(total=timeout_sec)) as resp:
                if resp.status not in (200, 206):
                    entry.probe_ok = False
                    return
                ct = (resp.headers.get("Content-Type") or "").lower()
                chunk = await resp.content.read(1024)
                if not chunk:
                    entry.probe_ok = False
                    return
                # Reject HTML error pages masquerading as HTTP 200
                head_txt = chunk[:256].lstrip().lower()
                if head_txt.startswith((b"<!doctype", b"<html", b"<?xml", b"{")) or "text/html" in ct:
                    entry.probe_ok = False
                    return
                # Valid HLS manifest, MPEG-TS sync byte (0x47), FLV, MP4/fMP4, or media content-type
                is_hls = b"#extm3u" in head_txt
                is_ts = chunk[0] == 0x47 or (len(chunk) > 188 and chunk[188] == 0x47)
                is_flv = chunk[:3] == b"FLV"
                is_media_ct = any(k in ct for k in ("mpegurl", "mp2t", "video/", "octet-stream", "flv"))
                entry.probe_ok = bool(is_hls or is_ts or is_flv or is_media_ct)
                if entry.probe_ok:
                    entry.latency_ms = round((time.monotonic() - t0) * 1000.0, 1)
        except Exception:
            entry.probe_ok = False


def render_m3u(grouped: Dict[str, List[Tuple[str, str, str, str, int, List[RawEntry]]]], epg_url: str) -> str:
    out = [f'#EXTM3U x-tvg-url="{epg_url}"']
    for grp in GROUP_ORDER:
        items = grouped.get(grp, [])
        items.sort(key=lambda x: (x[4], x[1]))
        for _, dname, tvg_id, logo_url, _, lines in items:
            for e in lines:
                attrs = [f'tvg-id="{tvg_id}"', f'tvg-name="{dname}"']
                if logo_url:
                    attrs.append(f'tvg-logo="{logo_url}"')
                attrs.append(f'group-title="{grp}"')
                if e.catchup:
                    attrs.append(f'catchup="{e.catchup}"')
                if e.catchup_source:
                    attrs.append(f'catchup-source="{e.catchup_source}"')
                if e.catchup_days:
                    attrs.append(f'catchup-days="{e.catchup_days}"')
                out.append(f'#EXTINF:-1 {" ".join(attrs)},{dname}')
                for hk, hv in e.headers.items():
                    if hk == "User-Agent":
                        out.append(f"#EXTVLCOPT:http-user-agent={hv}")
                    elif hk == "Referer":
                        out.append(f"#EXTVLCOPT:http-referrer={hv}")
                out.append(e.url)
    return "\n".join(out) + "\n"


async def main() -> None:
    cfg = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
    epg_url = cfg.get("epg_url", "")
    logo_base = cfg.get("logo_base", "").rstrip("/")
    max_lines = int(cfg.get("max_lines_per_channel", 4))
    probe_mode = os.environ.get("PROBE_MODE", cfg.get("probe_mode", "smart")).lower()
    concurrency = int(cfg.get("probe_concurrency", 40))
    timeout_sec = float(cfg.get("probe_timeout_sec", 6.0))
    min_keep_ratio = float(cfg.get("min_keep_ratio_for_strict_drop", 0.22))
    drop_groups = cfg.get("drop_groups", [])
    blacklist = [b.lower() for b in cfg.get("blacklist_url_keywords", [])]

    connector = aiohttp.TCPConnector(limit=concurrency * 2, ssl=False)
    async with aiohttp.ClientSession(connector=connector, headers={"User-Agent": UA}) as session:
        epg_index = await fetch_epg_index(session, epg_url)

        all_entries: List[RawEntry] = []
        seen_urls = set()
        for src in cfg["sources"]:
            try:
                async with session.get(src["url"], timeout=aiohttp.ClientTimeout(total=20)) as resp:
                    if resp.status != 200:
                        print(f"[WARN] Source {src['name']} HTTP {resp.status}")
                        continue
                    text = await resp.text(errors="ignore")
                parsed = parse_m3u_or_txt(text, src["name"], src["priority"], bool(src.get("trusted_cn", True)), drop_groups, blacklist)
                deduped = []
                for e in parsed:
                    norm_u = e.url.split("|", 1)[0].strip()
                    if norm_u not in seen_urls:
                        seen_urls.add(norm_u)
                        deduped.append(e)
                print(f"[INFO] Source {src['name']}: {len(deduped)} unique entries")
                all_entries.extend(deduped)
            except Exception as exc:
                print(f"[WARN] Source {src['name']} failed: {exc}")

        # Probe IPv4 entries (GitHub Actions runners usually lack public IPv6 routing)
        if probe_mode in ("smart", "strict"):
            sem = asyncio.Semaphore(concurrency)
            ipv4_targets = [e for e in all_entries if e.ip_stack == "ipv4"]
            await asyncio.gather(*(probe_entry(session, sem, e, timeout_sec) for e in ipv4_targets))

        # Per-source geo-block detection
        src_totals: Dict[str, int] = defaultdict(int)
        src_passed: Dict[str, int] = defaultdict(int)
        for e in all_entries:
            if e.ip_stack == "ipv4":
                src_totals[e.source_name] += 1
                if e.probe_ok:
                    src_passed[e.source_name] += 1

        geo_protected_sources = set()
        for sname, total in src_totals.items():
            ratio = (src_passed[sname] / total) if total else 0.0
            print(f"[INFO] Probe pass rate {sname}: {src_passed[sname]}/{total} ({ratio:.1%})")
            if probe_mode == "smart" and ratio < min_keep_ratio:
                geo_protected_sources.add(sname)
                print(f"[INFO] Geo-protection activated for {sname} (keeping trusted CN lines as fallback)")

    def build_variant(stack_filter: Optional[str]) -> Tuple[str, int, int]:
        by_channel: Dict[str, List[RawEntry]] = defaultdict(list)
        meta: Dict[str, Tuple[str, str, str, int]] = {}
        for e in all_entries:
            if stack_filter and e.ip_stack != stack_filter:
                continue
            if e.ip_stack == "ipv4" and probe_mode == "strict" and not e.probe_ok:
                continue
            if e.ip_stack == "ipv4" and probe_mode == "smart" and not e.probe_ok and e.source_name not in geo_protected_sources:
                continue
            ckey, dname, grp, lkey, rank = classify_channel(e.name, e.group)
            if not ckey or ckey == "ch-":
                continue
            by_channel[ckey].append(e)
            if ckey not in meta or rank < meta[ckey][3]:
                meta[ckey] = (dname, grp, lkey, rank)

        grouped: Dict[str, List[Tuple[str, str, str, str, int, List[RawEntry]]]] = defaultdict(list)
        total_lines = 0
        for ckey, lines in by_channel.items():
            dname, grp, lkey, rank = meta[ckey]
            # Sort: verified reachable first -> lowest latency -> IPv4 before IPv6 -> source priority
            lines.sort(key=lambda e: (0 if e.probe_ok else 1, e.latency_ms, 0 if e.ip_stack == "ipv4" else 1, e.source_priority))
            selected = lines[:max_lines]
            total_lines += len(selected)
            tvg_id = (
                epg_index.get(ckey)
                or epg_index.get(compact_key(dname))
                or next((e.tvg_id for e in selected if e.tvg_id), "")
                or lkey
            )
            upstream_logo = next((e.tvg_logo for e in selected if e.tvg_logo), "")
            logo_url = upstream_logo or (f"{logo_base}/{urllib.parse.quote(lkey)}.png" if logo_base else "")
            grouped[grp].append((ckey, dname, tvg_id, logo_url, rank, selected))

        return render_m3u(grouped, epg_url), len(by_channel), total_lines

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    ipv4_m3u, c4, l4 = build_variant("ipv4")
    ipv6_m3u, c6, l6 = build_variant("ipv6")
    all_m3u, ca, la = build_variant(None)

    (OUT_DIR / "ipv4.m3u").write_text(ipv4_m3u, encoding="utf-8")
    (OUT_DIR / "ipv6.m3u").write_text(ipv6_m3u, encoding="utf-8")
    (OUT_DIR / "all.m3u").write_text(all_m3u, encoding="utf-8")
    stats = {
        "updated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "epg_url": epg_url,
        "epg_keys": len(epg_index),
        "probe_mode": probe_mode,
        "ipv4": {"channels": c4, "lines": l4},
        "ipv6": {"channels": c6, "lines": l6},
        "all": {"channels": ca, "lines": la},
        "geo_protected_sources": sorted(geo_protected_sources),
    }
    (OUT_DIR / "stats.json").write_text(json.dumps(stats, ensure_ascii=False, indent=2), encoding="utf-8")
    print("[DONE]", json.dumps(stats, ensure_ascii=False))


if __name__ == "__main__":
    asyncio.run(main())
