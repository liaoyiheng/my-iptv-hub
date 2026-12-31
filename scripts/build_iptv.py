#!/usr/bin/env python3
"""
Irisoptic IPTV Aggregator, Cleaner, EPG Aligner & Live-Authenticity Prober (v2).
Outputs:
  - output/ipv4.m3u   (IPv4-only clean playlist, domestic official CDN preferred)
  - output/ipv6.m3u   (IPv6-only clean playlist, fanmingming + Guovin IPv6)
  - output/all.m3u    (Dual-stack playlist, IPv4 official CDN / verified live preferred then IPv6)
  - output/stats.json (Run telemetry including dropped fake VOD / mismatched URL counts)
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
from typing import Dict, List, Optional, Set, Tuple

import aiohttp

ROOT = Path(__file__).resolve().parents[1]
CONFIG_PATH = ROOT / "config" / "sources.json"
OUT_DIR = ROOT / "output"

UA = "VLC/3.0.20 LibVLC/3.0.20"

ATTR_RE = re.compile(r'([\w-]+)\s*=\s*(?:"([^"]*)"|([^\s",]+))')
DIRTY_RE = re.compile(
    r"[\u2600-\u27BF\U0001F300-\U0001FAFF\uFE00-\uFE0F\u200B-\u200D\uFEFF☘📡♥❤📺🔥⭐★☆🎬🎥⚽🏆💎✨🎉🚀📌🔴🟢🟡🔵⚪⚫▶►▸•·｜¦]+"
)
BRACKET_TAG_RE = re.compile(r"[\[\(（【「][^\]\)）】」]*[\]\)）】」]")
TOKEN_QUALITY_RE = re.compile(
    r"^(?:1080p|720p|2160p|4320p|576p|480p|fhd|uhd|hd|sd|50fps|60fps|25fps|50p|60p|25p|"
    r"hevc|h\.?265|h\.?264|ipv4|ipv6|v4|v6|backup|bak|高清|超清|标清|蓝光|原画|高码|备用|备线|\d+m|\d+mbps)$",
    re.IGNORECASE,
)
# Only strip trailing standalone quality/bitrate tokens; never glue digits across whitespace.
SUFFIX_TAG_RE = re.compile(
    r"(?:[\s\-_/]+(?:\d+m|\d+mbps|1080p|720p|2160p|4320p|4k|8k|fhd|uhd|hd|sd|50fps|60fps|25fps|50p|60p|25p|"
    r"hevc|h\.?265|h\.?264|ipv4|ipv6|v4|v6|backup|bak|高清|超清|标清|蓝光|原画|高码|备用|备线)|"
    r"(?:50fps|60fps|25fps|hevc|h\.?265|h\.?264|ipv6|ipv4|backup|高清|超清|标清|蓝光|备用|备线|fhd|uhd|hd|sd))$",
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

# (aliases, canonical_slug, display_name, group_name)
# Exact-match after stripping quality tags so sub-channels (e.g. 湖南卫视国际 / 新疆卫视维语 / 北京卫视纪实)
# are NEVER swallowed into the primary satellite channel.
SATELLITE_ALIASES: List[Tuple[List[str], str, str, str]] = [
    (["湖南卫视", "芒果卫视"], "hunan-weishi", "湖南卫视", "卫视频道"),
    (["浙江卫视"], "zhejiang-weishi", "浙江卫视", "卫视频道"),
    (["江苏卫视"], "jiangsu-weishi", "江苏卫视", "卫视频道"),
    (["东方卫视"], "dongfang-weishi", "东方卫视", "卫视频道"),
    (["北京卫视"], "beijing-weishi", "北京卫视", "卫视频道"),
    (["广东卫视"], "guangdong-weishi", "广东卫视", "卫视频道"),
    (["深圳卫视"], "shenzhen-weishi", "深圳卫视", "卫视频道"),
    (["安徽卫视"], "anhui-weishi", "安徽卫视", "卫视频道"),
    (["山东卫视"], "shandong-weishi", "山东卫视", "卫视频道"),
    (["天津卫视"], "tianjin-weishi", "天津卫视", "卫视频道"),
    (["湖北卫视"], "hubei-weishi", "湖北卫视", "卫视频道"),
    (["四川卫视"], "sichuan-weishi", "四川卫视", "卫视频道"),
    (["重庆卫视"], "chongqing-weishi", "重庆卫视", "卫视频道"),
    (["辽宁卫视"], "liaoning-weishi", "辽宁卫视", "卫视频道"),
    (["黑龙江卫视"], "heilongjiang-weishi", "黑龙江卫视", "卫视频道"),
    (["吉林卫视"], "jilin-weishi", "吉林卫视", "卫视频道"),
    (["河北卫视"], "hebei-weishi", "河北卫视", "卫视频道"),
    (["河南卫视"], "henan-weishi", "河南卫视", "卫视频道"),
    (["陕西卫视"], "shaanxi-weishi", "陕西卫视", "卫视频道"),
    (["山西卫视"], "shanxi-weishi", "山西卫视", "卫视频道"),
    (["江西卫视"], "jiangxi-weishi", "江西卫视", "卫视频道"),
    (["东南卫视", "福建卫视"], "dongnan-weishi", "东南卫视", "卫视频道"),
    (["广西卫视"], "guangxi-weishi", "广西卫视", "卫视频道"),
    (["云南卫视"], "yunnan-weishi", "云南卫视", "卫视频道"),
    (["贵州卫视"], "guizhou-weishi", "贵州卫视", "卫视频道"),
    (["海南卫视", "旅游卫视"], "hainan-weishi", "海南卫视", "卫视频道"),
    (["内蒙古卫视"], "neimenggu-weishi", "内蒙古卫视", "卫视频道"),
    (["新疆卫视"], "xinjiang-weishi", "新疆卫视", "卫视频道"),
    (["西藏卫视"], "xizang-weishi", "西藏卫视", "卫视频道"),
    (["宁夏卫视"], "ningxia-weishi", "宁夏卫视", "卫视频道"),
    (["青海卫视"], "qinghai-weishi", "青海卫视", "卫视频道"),
    (["甘肃卫视"], "gansu-weishi", "甘肃卫视", "卫视频道"),
    (["兵团卫视"], "bingtuan-weishi", "兵团卫视", "卫视频道"),
    (["厦门卫视"], "xiamen-weishi", "厦门卫视", "卫视频道"),
    (["三沙卫视"], "sansha-weishi", "三沙卫视", "卫视频道"),
    (["大湾区卫视", "南方卫视"], "dawanqu-weishi", "大湾区卫视", "卫视频道"),
    (["凤凰中文", "凤凰卫视中文台", "凤凰卫视中文"], "phoenix-chinese", "凤凰中文", "港澳台"),
    (["凤凰资讯", "凤凰卫视资讯台", "凤凰卫视资讯"], "phoenix-info", "凤凰资讯", "港澳台"),
    (["凤凰香港", "凤凰卫视香港台", "凤凰卫视香港"], "phoenix-hk", "凤凰香港", "港澳台"),
    (["翡翠台", "TVB翡翠台"], "tvb-jade", "翡翠台", "港澳台"),
    (["明珠台", "TVB明珠台"], "tvb-pearl", "明珠台", "港澳台"),
]

# Safe optional suffixes on primary satellite TV channels (NOT sub-channels like 国际/维语/藏语/纪实/卡酷)
SAFE_SATELLITE_TAIL_RE = re.compile(r"^(?:频道|综合|4k|8k|超高清)*$", re.IGNORECASE)

GROUP_ORDER = ["央视频道", "卫视频道", "数字与影剧", "体育赛事", "少儿动漫", "港澳台", "地方频道", "其他频道"]


@dataclass
class RawEntry:
    name: str
    group: str
    url: str
    source_name: str
    source_priority: int
    trusted_cn: bool
    keep_cn_cdn_on_geo_block: bool = True
    tvg_id: str = ""
    tvg_name: str = ""
    tvg_logo: str = ""
    catchup: str = ""
    catchup_source: str = ""
    catchup_days: str = ""
    headers: Dict[str, str] = field(default_factory=dict)
    ip_stack: str = "ipv4"
    is_preferred_cn_cdn: bool = False
    probe_ok: Optional[bool] = None
    probe_reason: str = ""
    latency_ms: float = 99999.0


def normalize_nfkc(text: str) -> str:
    return unicodedata.normalize("NFKC", text or "").replace("＋", "+")


def compact_key(text: str) -> str:
    s = normalize_nfkc(text)
    s = DIRTY_RE.sub("", s)
    return re.sub(r"[\s\-_‐‑–—－.·/\\\[\]()（）【】「」]+", "", s).lower()


def clean_display_name(raw: str) -> str:
    s = normalize_nfkc(raw).strip()
    s = DIRTY_RE.sub(" ", s)
    # Remove purely decorative / quality bracketed tokens like [4K], (高清), 【IPv6】, [50fps], [2M]
    # while keeping meaningful region/edition qualifiers like (欧洲), (美洲), (粤语), (维语).
    def _strip_bracket(match: re.Match) -> str:
        inner = match.group(0)[1:-1].strip()
        parts = [p for p in re.split(r"[\s\-_/·]+", inner) if p]
        if not parts:
            return " "
        if all(TOKEN_QUALITY_RE.match(p) or p.lower() in ("4k", "8k") for p in parts):
            return " "
        return " " + inner + " "

    s = BRACKET_TAG_RE.sub(_strip_bracket, s)
    s = re.sub(r"\s+", " ", s).strip()

    # Protect dedicated CCTV-4K / CCTV-8K channels before stripping trailing 4K/8K quality suffixes.
    is_dedicated_cctv_uhd = bool(re.match(r"^(?:cctv|中央电视台|中央台|中央|央视)[\s\-_]*(?:4k|8k)(?:[\s\-_]*超高清)?$", s, re.IGNORECASE))
    if is_dedicated_cctv_uhd:
        return re.sub(r"[\s\-_]+", "-", s.upper()).replace("CCTV4K", "CCTV-4K").replace("CCTV8K", "CCTV-8K")

    prev = None
    while prev != s:
        prev = s
        candidate = SUFFIX_TAG_RE.sub("", s).strip(" -_/")
        if candidate and not re.match(r"^(?:cctv|中央|央视)$", candidate, re.IGNORECASE):
            s = candidate
    return s or raw.strip()


def normalize_cctv(raw: str) -> Optional[Tuple[str, str, str, int]]:
    """
    Returns (canonical_key, display_name, logo_key, sort_order) if CCTV.
    Strictly preserves token boundaries so 'CCTV-1 4K' NEVER becomes 'cctv-14' and
    'CCTV-5+' / 'CCTV5p' / 'CCTV5加' / 'CCTV-5 体育赛事' NEVER collide with 'cctv-5'.
    """
    s = normalize_nfkc(raw).strip()
    s = DIRTY_RE.sub(" ", s)
    # Strip pure-quality brackets first so '[4K]' cannot glue its '4' onto 'CCTV-1'.
    def _strip_quality_bracket(m: re.Match) -> str:
        inner = m.group(0)[1:-1].strip()
        if any(k in inner for k in ("欧洲", "美洲", "亚洲")):
            return " " + inner + " "
        parts = [p for p in re.split(r"[\s\-_/]+", inner) if p]
        if parts and all(TOKEN_QUALITY_RE.match(p) or p.lower() in ("4k", "8k") for p in parts):
            return " "
        return " " + inner + " "

    s = BRACKET_TAG_RE.sub(_strip_quality_bracket, s)
    s = re.sub(r"\s+", " ", s).strip()

    m_prefix = re.match(r"^(?:cctv|中央电视台|中央台|中央|央视)[\s\-_.]*(.*)$", s, re.IGNORECASE)
    if not m_prefix:
        return None
    rest = m_prefix.group(1).strip()
    if not rest:
        return None
    rest_low = rest.lower()

    # Dedicated CCTV-4K / CCTV-8K (NOT 'CCTV-4 4K', which has a separator between '4' and '4K')
    if re.match(r"^4k(?:$|[\s\-_]+|超高清|高清|uhd|hdr)", rest_low):
        return ("cctv-4k", "CCTV-4K 超高清", "CCTV4K", 1045)
    if re.match(r"^8k(?:$|[\s\-_]+|超高清|高清|uhd|hdr)", rest_low):
        return ("cctv-8k", "CCTV-8K 超高清", "CCTV8K", 1085)

    # CCTV-5+ (must check BEFORE plain CCTV-5; sort right AFTER CCTV-5=1050!)
    if (
        re.match(r"^5[\s\-_]*(?:\+|plus|加|p(?=$|[\s\-_]|高清|超清|体育|赛事|hd|fhd))", rest_low)
        or re.match(r"^5[\s\-_]*(?:高清|超清|hd|fhd)[\s\-_]*\+", rest_low)
        or re.match(r"^5[\s\-_]*体育赛事", rest_low)
        or re.match(r"^五(?:套|台)?[\s\-_]*(?:\+|plus|加|体育赛事)", rest_low)
        or rest_low.startswith("体育赛事")
    ):
        return ("cctv-5+", "CCTV-5+ 体育赛事", "CCTV5+", 1055)

    # Numeric CCTV 1..17: capture ONLY contiguous digits immediately at start of rest
    # (never cross whitespace/separator to pick up '4K' or '2M').
    num: Optional[int] = None
    tail = rest_low
    m_num = re.match(r"^(\d+)(.*)$", rest_low)
    if m_num:
        cand = int(m_num.group(1))
        if 1 <= cand <= 17:
            num = cand
            tail = m_num.group(2)
    else:
        for cn, val in CN_NUM_MAP:
            if rest_low.startswith(cn):
                num = val
                tail = rest_low[len(cn):]
                break

    if num is None:
        return None

    # Separate CCTV-4 Europe / America from default Asia feed (different schedules & EPG!)
    if num == 4:
        if "欧洲" in tail or "eur" in tail:
            return ("cctv-4-europe", "CCTV-4 欧洲", "CCTV4", 1042)
        if "美洲" in tail or "ame" in tail:
            return ("cctv-4-america", "CCTV-4 美洲", "CCTV4", 1043)
        return ("cctv-4", CCTV_NAMES[4], "CCTV4", 1040)

    return (f"cctv-{num}", CCTV_NAMES[num], f"CCTV{num}", 1000 + num * 10)


def check_url_channel_mismatch(ckey: str, url: str) -> Optional[str]:
    """
    Detects glaring upstream mislabeling using URL path clues (e.g. Guovin labeling cctv5p.m3u8 as CCTV-5
    or cctv4k.m3u8 as CCTV-4). Returns a corrected canonical key or 'DROP' when incompatible.
    """
    path = urllib.parse.urlsplit(url.split("|", 1)[0]).path.lower()
    query = urllib.parse.urlsplit(url.split("|", 1)[0]).query.lower()
    hay = f"{path}?{query}"
    if ckey == "cctv-5" and re.search(r"(?:^|[^a-z0-9])cctv[-_]?5(?:p|plus|\+)(?:$|[^a-z0-9])", hay):
        return "cctv-5+"
    if ckey == "cctv-5+" and re.search(r"(?:^|[^a-z0-9])cctv[-_]?5(?:hd|sd|fhd)?(?:\.m3u8|$|[&?])", hay):
        return "DROP"
    if ckey == "cctv-4" and re.search(r"(?:^|[^a-z0-9])cctv[-_]?4k(?:$|[^a-z0-9])", hay):
        return "cctv-4k"
    if ckey == "cctv-8" and re.search(r"(?:^|[^a-z0-9])cctv[-_]?8k(?:$|[^a-z0-9])", hay):
        return "cctv-8k"
    return None


def classify_channel(raw_name: str, raw_group: str) -> Tuple[str, str, str, str, int]:
    """Returns (canonical_key, display_name, group_name, logo_key, sort_rank)."""
    cctv = normalize_cctv(raw_name)
    if cctv:
        ckey, dname, lkey, rank = cctv
        return ckey, dname, "央视频道", lkey, rank

    cleaned = clean_display_name(raw_name)
    comp = compact_key(cleaned)
    for idx, (aliases, slug, dname, grp) in enumerate(SATELLITE_ALIASES):
        for alias in aliases:
            ac = compact_key(alias)
            if comp == ac:
                return f"sat-{slug}", dname, grp, dname, 2000 + idx
            if comp.startswith(ac):
                tail = comp[len(ac):]
                if SAFE_SATELLITE_TAIL_RE.match(tail):
                    return f"sat-{slug}", dname, grp, dname, 2000 + idx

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


def is_preferred_cn_domain(url: str, preferred_domains: List[str]) -> bool:
    try:
        host = (urllib.parse.urlsplit(url.split("|", 1)[0]).hostname or "").lower()
    except Exception:
        return False
    return any(host == d or host.endswith("." + d) for d in preferred_domains)


def parse_m3u_or_txt(
    text: str,
    source_name: str,
    priority: int,
    trusted_cn: bool,
    keep_cn_cdn_on_geo_block: bool,
    drop_groups: List[str],
    blacklist: List[str],
    preferred_cn_domains: List[str],
) -> List[RawEntry]:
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
                            keep_cn_cdn_on_geo_block=keep_cn_cdn_on_geo_block,
                            tvg_id=pending_attrs.get("tvg-id", ""),
                            tvg_name=pending_attrs.get("tvg-name", ""),
                            tvg_logo=pending_attrs.get("tvg-logo", ""),
                            catchup=pending_attrs.get("catchup", ""),
                            catchup_source=pending_attrs.get("catchup-source", ""),
                            catchup_days=pending_attrs.get("catchup-days", ""),
                            headers=dict(pending_headers),
                            ip_stack=detect_ip_stack(url),
                            is_preferred_cn_cdn=is_preferred_cn_domain(url, preferred_cn_domains),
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
                        keep_cn_cdn_on_geo_block=keep_cn_cdn_on_geo_block,
                        ip_stack=detect_ip_stack(url),
                        is_preferred_cn_cdn=is_preferred_cn_domain(url, preferred_cn_domains),
                    ))
    return entries


def is_valid_stream_url(url: str, blacklist: List[str]) -> bool:
    base = url.split("|", 1)[0].strip()
    if not base.startswith(("http://", "https://")):
        return False
    low = base.lower()
    if any(b in low for b in blacklist):
        return False
    if any(ext in low for ext in (".jpg", ".png", ".webp", ".html", ".htm", ".apk", ".mp4")):
        return False
    return True


def is_fake_vod_hls(text: str) -> bool:
    """Rejects static VOD loops masquerading as live TV (e.g. Kuaishou clips / #EXT-X-ENDLIST)."""
    upper = text.upper()
    if "#EXT-X-ENDLIST" in upper or "#EXT-X-PLAYLIST-TYPE:VOD" in upper:
        return True
    # Static short clips often start at sequence 0 with 00000.ts / 00001.ts numbering.
    if "#EXT-X-MEDIA-SEQUENCE:0" in upper and re.search(r"(?:^|[/_.-])00000\.ts\b", text, re.IGNORECASE):
        return True
    return False


async def fetch_epg_index(session: aiohttp.ClientSession, epg_urls: List[str]) -> Dict[str, str]:
    """Downloads EPG XML/GZ (with fallback URLs) and builds canonical_key -> exact xmltv channel id."""
    mapping: Dict[str, str] = {}
    for epg_url in epg_urls:
        if not epg_url:
            continue
        try:
            async with session.get(epg_url, timeout=aiohttp.ClientTimeout(total=25)) as resp:
                if resp.status != 200:
                    continue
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
                    cleaned = clean_display_name(cand)
                    ck = compact_key(cleaned)
                    if ck:
                        mapping.setdefault(ck, cid)
                        mapping.setdefault(f"ch-{ck}", cid)
                    for aliases, slug, _, _ in SATELLITE_ALIASES:
                        for alias in aliases:
                            ac = compact_key(alias)
                            if ck == ac or (ck.startswith(ac) and SAFE_SATELLITE_TAIL_RE.match(ck[len(ac):])):
                                mapping.setdefault(f"sat-{slug}", cid)
            if mapping:
                print(f"[INFO] EPG index loaded: {len(mapping)} match keys from {epg_url}")
                return mapping
        except Exception as exc:
            print(f"[WARN] EPG alignment fetch failed ({epg_url}): {exc}")
    return mapping


async def probe_entry(session: aiohttp.ClientSession, sem: asyncio.Semaphore, entry: RawEntry, timeout_sec: float) -> None:
    target = entry.url.split("|", 1)[0].strip()
    headers = {"User-Agent": entry.headers.get("User-Agent", UA)}
    if "Referer" in entry.headers:
        headers["Referer"] = entry.headers["Referer"]
    # Don't send Range header on .m3u8 so we can read full playlist up to 8KB to detect #EXT-X-ENDLIST.
    if not target.split("?", 1)[0].lower().endswith((".m3u8", ".m3u")):
        headers["Range"] = "bytes=0-4095"
    async with sem:
        t0 = time.monotonic()
        try:
            async with session.get(target, headers=headers, allow_redirects=True, timeout=aiohttp.ClientTimeout(total=timeout_sec)) as resp:
                if resp.status not in (200, 206):
                    entry.probe_ok = False
                    entry.probe_reason = f"http_{resp.status}"
                    return
                ct = (resp.headers.get("Content-Type") or "").lower()
                # Reject static MP4 files pretending to be live TV
                if "video/mp4" in ct or "application/mp4" in ct:
                    entry.probe_ok = False
                    entry.probe_reason = "fake_mp4"
                    return
                chunk = await resp.content.read(8192)
                if not chunk:
                    entry.probe_ok = False
                    entry.probe_reason = "empty"
                    return
                head_txt = chunk[:256].lstrip().lower()
                if head_txt.startswith((b"<!doctype", b"<html", b"<?xml", b"{")) or "text/html" in ct:
                    entry.probe_ok = False
                    entry.probe_reason = "html_error"
                    return
                is_hls = b"#extm3u" in head_txt
                if is_hls:
                    decoded = chunk.decode("utf-8", errors="ignore")
                    if is_fake_vod_hls(decoded):
                        entry.probe_ok = False
                        entry.probe_reason = "fake_vod_hls"
                        return
                is_ts = chunk[0] == 0x47 or (len(chunk) > 188 and chunk[188] == 0x47)
                is_flv = chunk[:3] == b"FLV"
                is_media_ct = any(k in ct for k in ("mpegurl", "mp2t", "octet-stream", "flv"))
                entry.probe_ok = bool(is_hls or is_ts or is_flv or is_media_ct)
                if entry.probe_ok:
                    entry.latency_ms = round((time.monotonic() - t0) * 1000.0, 1)
                    entry.probe_reason = "ok"
                else:
                    entry.probe_reason = "non_stream"
        except Exception:
            entry.probe_ok = False
            entry.probe_reason = "timeout_or_net"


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
    epg_urls = [epg_url] + list(cfg.get("epg_fallback_urls", []))
    logo_base = cfg.get("logo_base", "").rstrip("/")
    max_lines = int(cfg.get("max_lines_per_channel", 4))
    probe_mode = os.environ.get("PROBE_MODE", cfg.get("probe_mode", "smart")).lower()
    concurrency = int(cfg.get("probe_concurrency", 40))
    timeout_sec = float(cfg.get("probe_timeout_sec", 6.0))
    min_keep_ratio = float(cfg.get("min_keep_ratio_for_strict_drop", 0.22))
    max_dup_channels = int(cfg.get("max_duplicate_url_channels", 3))
    drop_groups = cfg.get("drop_groups", [])
    preferred_cn_domains = [d.lower() for d in cfg.get("preferred_cn_cdn_domains", [])]
    blacklist = [b.lower() for b in cfg.get("blacklist_url_keywords", [])]

    connector = aiohttp.TCPConnector(limit=concurrency * 2, ssl=False)
    async with aiohttp.ClientSession(connector=connector, headers={"User-Agent": UA}) as session:
        epg_index = await fetch_epg_index(session, epg_urls)

        all_entries: List[RawEntry] = []
        url_to_channels: Dict[str, Set[str]] = defaultdict(set)
        seen_per_channel: Set[Tuple[str, str]] = set()
        for src in cfg["sources"]:
            try:
                async with session.get(src["url"], timeout=aiohttp.ClientTimeout(total=20)) as resp:
                    if resp.status != 200:
                        print(f"[WARN] Source {src['name']} HTTP {resp.status}")
                        continue
                    text = await resp.text(errors="ignore")
                parsed = parse_m3u_or_txt(
                    text,
                    src["name"],
                    src["priority"],
                    bool(src.get("trusted_cn", True)),
                    bool(src.get("keep_cn_cdn_on_geo_block", True)),
                    drop_groups,
                    blacklist,
                    preferred_cn_domains,
                )
                kept = 0
                for e in parsed:
                    norm_u = e.url.split("|", 1)[0].strip()
                    ckey = classify_channel(e.name, e.group)[0]
                    if not ckey or ckey == "ch-":
                        continue
                    url_to_channels[norm_u].add(ckey)
                    if (ckey, norm_u) in seen_per_channel:
                        continue
                    seen_per_channel.add((ckey, norm_u))
                    all_entries.append(e)
                    kept += 1
                print(f"[INFO] Source {src['name']}: {kept} unique channel-lines")
            except Exception as exc:
                print(f"[WARN] Source {src['name']} failed: {exc}")

        # Drop cross-channel placeholder URLs (identical URL reused across >= N distinct channels)
        placeholder_urls = {u for u, chs in url_to_channels.items() if len(chs) >= max_dup_channels}
        if placeholder_urls:
            before = len(all_entries)
            all_entries = [e for e in all_entries if e.url.split("|", 1)[0].strip() not in placeholder_urls]
            print(f"[INFO] Dropped {before - len(all_entries)} cross-channel placeholder entries ({len(placeholder_urls)} URLs)")

        # Probe IPv4 entries (GitHub Actions runners usually lack public IPv6 routing)
        if probe_mode in ("smart", "strict"):
            sem = asyncio.Semaphore(concurrency)
            ipv4_targets = [e for e in all_entries if e.ip_stack == "ipv4"]
            await asyncio.gather(*(probe_entry(session, sem, e, timeout_sec) for e in ipv4_targets))

        fake_dropped = sum(1 for e in all_entries if e.probe_reason in ("fake_vod_hls", "fake_mp4"))
        print(f"[INFO] Detected {fake_dropped} fake VOD / static MP4 streams during probe")

        # Per-source geo-block detection (never revive confirmed fake VOD/MP4 streams!)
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

    reclassified_count = 0
    dropped_mismatch_count = 0

    def build_variant(stack_filter: Optional[str]) -> Tuple[str, int, int]:
        nonlocal reclassified_count, dropped_mismatch_count
        by_channel: Dict[str, List[RawEntry]] = defaultdict(list)
        meta: Dict[str, Tuple[str, str, str, int]] = {}
        seen_url_in_ch: Dict[str, Set[str]] = defaultdict(set)

        for e in all_entries:
            if stack_filter and e.ip_stack != stack_filter:
                continue
            # Always drop confirmed fake VOD/MP4/HTML errors regardless of geo-protection
            if e.probe_reason in ("fake_vod_hls", "fake_mp4", "html_error", "non_stream"):
                continue
            if e.ip_stack == "ipv4":
                if probe_mode == "strict" and not e.probe_ok:
                    continue
                if probe_mode == "smart" and not e.probe_ok:
                    # Keep domestic official broadcaster CDNs that geo-block US GitHub Actions runners
                    is_geo_blocked_cn = (
                        e.is_preferred_cn_cdn
                        and e.keep_cn_cdn_on_geo_block
                        and e.probe_reason in ("http_403", "timeout_or_net")
                    )
                    if not is_geo_blocked_cn and e.source_name not in geo_protected_sources:
                        continue

            ckey, dname, grp, lkey, rank = classify_channel(e.name, e.group)
            if not ckey or ckey == "ch-":
                continue

            fix = check_url_channel_mismatch(ckey, e.url)
            if fix == "DROP":
                if stack_filter is None:
                    dropped_mismatch_count += 1
                continue
            if fix is not None and fix != ckey:
                if stack_filter is None:
                    reclassified_count += 1
                cctv_fixed = normalize_cctv(fix)
                if cctv_fixed:
                    ckey, dname, lkey, rank = cctv_fixed
                    grp = "央视频道"

            norm_u = e.url.split("|", 1)[0].strip()
            if norm_u in seen_url_in_ch[ckey]:
                continue
            seen_url_in_ch[ckey].add(norm_u)
            by_channel[ckey].append(e)
            if ckey not in meta or rank < meta[ckey][3]:
                meta[ckey] = (dname, grp, lkey, rank)

        grouped: Dict[str, List[Tuple[str, str, str, str, int, List[RawEntry]]]] = defaultdict(list)
        total_lines = 0
        for ckey, lines in by_channel.items():
            dname, grp, lkey, rank = meta[ckey]
            # Sort priority:
            # 1) Domestic official broadcaster CDN (verified live or geo-blocked CN CDN) beats US relay IPs
            # 2) Verified live HTTP 200 over unprobed/geo-protected fallback
            # 3) Curated source priority (vbskycn > guovin > fanmingming)
            # 4) IPv4 before IPv6 (when mixed in all.m3u), then latency
            lines.sort(
                key=lambda e: (
                    0 if e.is_preferred_cn_cdn else 1,
                    0 if e.probe_ok else 1,
                    e.source_priority,
                    0 if e.ip_stack == "ipv4" else 1,
                    e.latency_ms,
                )
            )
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
        "fake_vod_dropped": fake_dropped,
        "placeholder_urls_dropped": len(placeholder_urls),
        "url_mismatch_reclassified": reclassified_count,
        "url_mismatch_dropped": dropped_mismatch_count,
        "geo_protected_sources": sorted(geo_protected_sources),
    }
    (OUT_DIR / "stats.json").write_text(json.dumps(stats, ensure_ascii=False, indent=2), encoding="utf-8")
    print("[DONE]", json.dumps(stats, ensure_ascii=False))


if __name__ == "__main__":
    asyncio.run(main())
