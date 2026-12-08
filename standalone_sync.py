#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
蓝奏云优享版直连 到 专属夸克网盘 独立多线程全速云端中转工具 (Concurrent & Indexed Sync)
================================================================================
本脚本为独立自包含版本，专为 GitHub Actions 云端全速运转设计：
- 原生直连蓝奏云优享版 (ilanzou.com)，账号密码自动登录续期，边翻页边搬运；
- 零私有业务代码泄露风险（公开安全）；
- 仅依赖 requests 基础库（内置纯 Python AES-128-ECB 加密），秒速启动；
- 多线程高并发流水线传输，单本下载/上传自动重试 3 次，消除跨国网络抖动；
- 实时输出轻量级索引文件 (data/synced_index_001.jsonl.gz)，供机器人 1 秒内免扫描导入；
- 具备两级分桶、断点持久化与安全熔断机制。
"""

import os
import sys
import re
import time
import json
import gzip
import random
import hashlib
import base64
import argparse
import logging
import queue
import threading
import collections
import atexit
from datetime import datetime, timezone
from urllib.parse import urlparse, urlunparse, quote
import requests

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)
logger = logging.getLogger("StandaloneCloudSync")

CHECKPOINT_FILE = os.environ.get("SYNC_CHECKPOINT_FILE", "data/sync_checkpoint.json")
INDEX_FILE = os.environ.get("SYNC_INDEX_FILE", "data/synced_index_001.jsonl.gz")
MANIFEST_FILE = os.environ.get("SYNC_MANIFEST_FILE", "data/index_manifest.json")
FAILED_FILE = os.environ.get("SYNC_FAILED_FILE", "data/failed_books.jsonl")

# 默认配置（支持通过环境变量或 Secrets 动态传入，代码中不包含任何敏感明文）
DEFAULT_QUARK_COOKIE = ""
BOOK_EXTENSIONS = (".txt", ".epub", ".zip", ".mobi", ".azw3", ".pdf", ".azw", ".rar", ".7z")


# ==================== 纯 Python AES-128-ECB (零第三方加密依赖) ====================
_AES_SBOX = (
    0x63,0x7c,0x77,0x7b,0xf2,0x6b,0x6f,0xc5,0x30,0x01,0x67,0x2b,0xfe,0xd7,0xab,0x76,
    0xca,0x82,0xc9,0x7d,0xfa,0x59,0x47,0xf0,0xad,0xd4,0xa2,0xaf,0x9c,0xa4,0x72,0xc0,
    0xb7,0xfd,0x93,0x26,0x36,0x3f,0xf7,0xcc,0x34,0xa5,0xe5,0xf1,0x71,0xd8,0x31,0x15,
    0x04,0xc7,0x23,0xc3,0x18,0x96,0x05,0x9a,0x07,0x12,0x80,0xe2,0xeb,0x27,0xb2,0x75,
    0x09,0x83,0x2c,0x1a,0x1b,0x6e,0x5a,0xa0,0x52,0x3b,0xd6,0xb3,0x29,0xe3,0x2f,0x84,
    0x53,0xd1,0x00,0xed,0x20,0xfc,0xb1,0x5b,0x6a,0xcb,0xbe,0x39,0x4a,0x4c,0x58,0xcf,
    0xd0,0xef,0xaa,0xfb,0x43,0x4d,0x33,0x85,0x45,0xf9,0x02,0x7f,0x50,0x3c,0x9f,0xa8,
    0x51,0xa3,0x40,0x8f,0x92,0x9d,0x38,0xf5,0xbc,0xb6,0xda,0x21,0x10,0xff,0xf3,0xd2,
    0xcd,0x0c,0x13,0xec,0x5f,0x97,0x44,0x17,0xc4,0xa7,0x7e,0x3d,0x64,0x5d,0x19,0x73,
    0x60,0x81,0x4f,0xdc,0x22,0x2a,0x90,0x88,0x46,0xee,0xb8,0x14,0xde,0x5e,0x0b,0xdb,
    0xe0,0x32,0x3a,0x0a,0x49,0x06,0x24,0x5c,0xc2,0xd3,0xac,0x62,0x91,0x95,0xe4,0x79,
    0xe7,0xc8,0x37,0x6d,0x8d,0xd5,0x4e,0xa9,0x6c,0x56,0xf4,0xea,0x65,0x7a,0xae,0x08,
    0xba,0x78,0x25,0x2e,0x1c,0xa6,0xb4,0xc6,0xe8,0xdd,0x74,0x1f,0x4b,0xbd,0x8b,0x8a,
    0x70,0x3e,0xb5,0x66,0x48,0x03,0xf6,0x0e,0x61,0x35,0x57,0xb9,0x86,0xc1,0x1d,0x9e,
    0xe1,0xf8,0x98,0x11,0x69,0xd9,0x8e,0x94,0x9b,0x1e,0x87,0xe9,0xce,0x55,0x28,0xdf,
    0x8c,0xa1,0x89,0x0d,0xbf,0xe6,0x42,0x68,0x41,0x99,0x2d,0x0f,0xb0,0x54,0xbb,0x16,
)
_AES_RCON = (0x01, 0x02, 0x04, 0x08, 0x10, 0x20, 0x40, 0x80, 0x1b, 0x36)


def _aes_xtime(a: int) -> int:
    return ((a << 1) ^ 0x1b) & 0xff if (a & 0x80) else (a << 1)


def _aes_key_expansion_128(key: bytes) -> list:
    w = [list(key[i * 4:(i + 1) * 4]) for i in range(4)]
    for i in range(4, 44):
        temp = list(w[i - 1])
        if i % 4 == 0:
            temp = [
                _AES_SBOX[temp[1]] ^ _AES_RCON[i // 4 - 1],
                _AES_SBOX[temp[2]],
                _AES_SBOX[temp[3]],
                _AES_SBOX[temp[0]],
            ]
        w.append([w[i - 4][j] ^ temp[j] for j in range(4)])
    return [sum((w[r * 4 + c] for c in range(4)), []) for r in range(11)]


def _aes128_ecb_encrypt_hex(plaintext: str, key: bytes = b"lanZouY-disk-app") -> str:
    """使用 AES-128-ECB + PKCS7 填充加密字符串并返回小写 Hex 编码"""
    raw = plaintext.encode("utf-8")
    pad_len = 16 - (len(raw) % 16)
    padded = raw + bytes([pad_len]) * pad_len
    rks = _aes_key_expansion_128(key)
    out = bytearray()
    for offset in range(0, len(padded), 16):
        s = list(padded[offset:offset + 16])
        for i in range(16):
            s[i] ^= rks[0][i]
        for rnd in range(1, 11):
            s = [_AES_SBOX[b] for b in s]
            s[1], s[5], s[9], s[13] = s[5], s[9], s[13], s[1]
            s[2], s[6], s[10], s[14] = s[10], s[14], s[2], s[6]
            s[3], s[7], s[11], s[15] = s[15], s[3], s[7], s[11]
            if rnd < 10:
                for c in range(4):
                    a = s[c * 4:(c + 1) * 4]
                    t = a[0] ^ a[1] ^ a[2] ^ a[3]
                    u = a[0]
                    s[c * 4 + 0] ^= t ^ _aes_xtime(a[0] ^ a[1])
                    s[c * 4 + 1] ^= t ^ _aes_xtime(a[1] ^ a[2])
                    s[c * 4 + 2] ^= t ^ _aes_xtime(a[2] ^ a[3])
                    s[c * 4 + 3] ^= t ^ _aes_xtime(a[3] ^ u)
            for i in range(16):
                s[i] ^= rks[rnd][i]
        out.extend(s)
    return bytes(out).hex()



def clean_book_title(raw_name: str) -> str:
    """去除常见电子书扩展名，提取纯书名"""
    t = raw_name.strip()
    for ext in [".txt", ".epub", ".mobi", ".azw3", ".pdf", ".azw", ".zip", ".rar", ".7z"]:
        if t.lower().endswith(ext):
            t = t[:-len(ext)].strip()
            break
    return t


class QuarkClient:
    """独立夸克网盘 API 客户端"""
    def __init__(self, session: requests.Session = None):
        self.session = session or requests.Session()
        self.headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
            "Accept": "application/json, text/plain, */*",
            "Origin": "https://pan.quark.cn",
            "Referer": "https://pan.quark.cn/"
        }

    def check_login(self, cookie: str):
        if not cookie:
            return False, "Cookie 为空"
        url = "https://pan.quark.cn/account/info?fr=pc&platform=pc"
        h = dict(self.headers)
        h["Cookie"] = cookie.strip()
        last_err = None
        for attempt in range(1, 4):
            try:
                resp = self.session.get(url, headers=h, timeout=45)
                data = resp.json()
                if data.get("code") == "OK" or data.get("success") is True:
                    return True, data.get("data", {}).get("nickname", "已登录用户")
                return False, f"登录失败: {data.get('message', '未知错误')}"
            except Exception as e:
                last_err = e
                if attempt < 3:
                    time.sleep(2.0)
        return False, f"请求异常: {last_err}"

    def list_folder_contents(self, parent_fid: str, cookie: str) -> list:
        """分页拉取指定夸克目录下的全部条目 (使用真实分页参数 _page/_size/_sort)"""
        base_url = "https://drive-pc.quark.cn/1/clouddrive/file/sort?pr=ucpro&fr=pc&uc_param_str="
        h = dict(self.headers)
        h["Cookie"] = cookie.strip()
        page_size = 50
        max_pages = 200
        all_items = []
        seen_fids = set()
        for page in range(1, max_pages + 1):
            try:
                query = (
                    f"pdir_fid={parent_fid}&_page={page}&_size={page_size}"
                    f"&_fetch_total=1&_fetch_sub_dirs=0&_sort=file_type:asc,updated_at:desc"
                )
                resp = self.session.get(f"{base_url}&{query}", headers=h, timeout=30)
                data = resp.json()
                if data.get("code") not in (0, 31004, 401):
                    alt_query = (
                        f"parent_id={parent_fid}&_page={page}&_size={page_size}"
                        f"&_fetch_total=1&_fetch_sub_dirs=0&_sort=file_type:asc,updated_at:desc"
                    )
                    resp = self.session.get(f"{base_url}&{alt_query}", headers=h, timeout=30)
                    data = resp.json()
                if data.get("code") == 0:
                    items = data.get("data", {}).get("list", [])
                    if not items:
                        break
                    new_in_page = 0
                    for item in items:
                        fid = item.get("fid")
                        if fid and fid not in seen_fids:
                            seen_fids.add(fid)
                            new_in_page += 1
                            all_items.append(item)
                        elif not fid:
                            all_items.append(item)
                    if new_in_page == 0:
                        break
                    meta = data.get("metadata") or {}
                    total = meta.get("_total") or data.get("data", {}).get("total") or 0
                    if (total and len(all_items) >= total) or len(items) < page_size:
                        break
                else:
                    break
            except Exception:
                break
        return all_items

    def find_fid_in_parent(self, parent_fid: str, name: str, cookie: str, folder_only: bool = True):
        items = self.list_folder_contents(parent_fid, cookie)
        for item in items:
            f_name = item.get("file_name", "")
            is_folder = item.get("file_type") == 1 or item.get("dir") is True or item.get("is_dir") is True
            if f_name == name:
                if folder_only and not is_folder:
                    continue
                return item.get("fid")
        return None

    def mkdir(self, parent_fid: str, name: str, cookie: str):
        url = "https://drive-pc.quark.cn/1/clouddrive/file?pr=ucpro&fr=pc&uc_param_str="
        h = dict(self.headers)
        h["Cookie"] = cookie.strip()
        h["Content-Type"] = "application/json"
        payload = {"pdir_fid": parent_fid, "file_name": name}
        try:
            resp = self.session.post(url, headers=h, json=payload, timeout=20)
            data = resp.json()
            if data.get("code") == 0:
                return data.get("data", {}).get("fid")
            if str(data.get("code")) == "23008" or "同名冲突" in str(data.get("message")):
                return self.find_fid_in_parent(parent_fid, name, cookie, folder_only=True)
            return None
        except Exception as e:
            logger.error(f"创建目录异常: {e}")
            return None

    def resolve_path(self, path: str, cookie: str, create: bool = False):
        parts = [p for p in path.split("/") if p]
        if not parts:
            return "0"
        curr_fid = "0"
        for part in parts:
            fid = self.find_fid_in_parent(curr_fid, part, cookie, folder_only=True)
            if not fid:
                if create:
                    fid = self.mkdir(curr_fid, part, cookie)
                    if not fid:
                        return None
                else:
                    return None
            curr_fid = fid
        return curr_fid

    def upload_data(self, parent_fid: str, filename: str, data: bytes, cookie: str) -> str:
        """完整夸克网盘分片与秒传协议实现 (含完整 CompleteMultipartUpload 合并协议与退避重试)"""
        # 清洗文件名中的操作系统非法字符 (\ / : * ? " < > |)，防止夸克服务端异常
        filename = re.sub(r'[\\/:*?"<>|]', '_', filename).strip()
        if not filename:
            filename = f"novel_{int(time.time())}.txt"

        file_size = len(data)
        file_md5 = hashlib.md5(data).hexdigest()
        file_sha1 = hashlib.sha1(data).hexdigest()
        base_url = "https://drive-pc.quark.cn/1/clouddrive/file/upload"
        headers = dict(self.headers)
        headers["Cookie"] = cookie.strip()
        headers["Content-Type"] = "application/json"

        # 1. 预上传 (Pre-upload, 带 3 次退避重试防境外网络抖动)
        pre_payload = {
            "file_name": filename, "file_size": file_size, "size": file_size,
            "pdir_fid": parent_fid, "md5": file_md5, "sha1": file_sha1,
            "upload_type": 1, "format_type": "other"
        }
        pre_data = {}
        for p_attempt in range(1, 4):
            try:
                resp = self.session.post(f"{base_url}/pre?pr=ucpro&fr=pc&uc_param_str=", headers=headers, json=pre_payload, timeout=45)
                pre_data = resp.json()
                # 若服务端报告 size mismatch，自动剔除 hash 并切换为大文件通用分片预上传通道重试
                if pre_data.get("code") != 0 and "size mismatch" in pre_data.get("message", "").lower():
                    logger.warning(f"《{filename}》预上传触发服务端哈希大小冲突 (size mismatch)，自动切换为大文件通用多分片预上传通道重试...")
                    fallback_payload = dict(pre_payload)
                    fallback_payload.pop("md5", None)
                    fallback_payload.pop("sha1", None)
                    fallback_payload["upload_type"] = 2 if file_size > 5 * 1024 * 1024 else 1
                    resp = self.session.post(f"{base_url}/pre?pr=ucpro&fr=pc&uc_param_str=", headers=headers, json=fallback_payload, timeout=45)
                    pre_data = resp.json()
                break
            except Exception as pe:
                if p_attempt == 3:
                    raise RuntimeError(f"预上传网络超时: {pe}")
                time.sleep(1.0 * p_attempt)

        if pre_data.get("code") != 0:
            raise RuntimeError(f"预上传失败: {pre_data.get('message')}")

        d = pre_data.get("data", {})
        task_id = d.get("task_id") or d.get("upload_id")
        upload_id = d.get("upload_id") or task_id
        obj_key = d.get("obj_key", "")
        bucket = d.get("bucket", "")
        auth_info = d.get("auth_info", "")

        callback_obj = d.get("callback")
        b64_callback = ""
        if callback_obj:
            try:
                cb_json = json.dumps(callback_obj, separators=(',', ':'))
                b64_callback = base64.b64encode(cb_json.encode('utf-8')).decode('utf-8')
            except Exception:
                pass

        # 1.1 一级秒传成功
        if d.get("finish") and d.get("fid"):
            return d.get("fid")

        # 2. 二级 Hash 秒传检测 (带 3 次重试)
        hash_url = "https://drive-pc.quark.cn/1/clouddrive/file/update/hash?pr=ucpro&fr=pc&uc_param_str="
        hash_payload = {"md5": file_md5, "sha1": file_sha1, "upload_id": upload_id, "task_id": task_id, "size": file_size}
        for h_attempt in range(1, 4):
            try:
                h_resp = self.session.post(hash_url, headers=headers, json=hash_payload, timeout=45)
                h_data = h_resp.json()
                if h_data.get("code") == 0 and h_data.get("data", {}).get("finish"):
                    fid = h_data.get("data", {}).get("fid")
                    if fid:
                        return fid
                break
            except Exception:
                if h_attempt == 3:
                    pass
                time.sleep(1.0)

        # 3. 动态切块与分片上传 (针对超过 5MB 的大文件自动按 5MB 分片，小文件 1 块直传)
        CHUNK_SIZE = 5 * 1024 * 1024  # 5MB 标准安全分块
        chunks = [data[i:i + CHUNK_SIZE] for i in range(0, file_size, CHUNK_SIZE)] if file_size > 0 else [b""]
        part_etags = []

        _days = ['Mon','Tue','Wed','Thu','Fri','Sat','Sun']
        _months = ['','Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec']
        mime_type = "application/octet-stream"
        public_domain = f"{bucket}.pds.quark.cn" if bucket else "pds.quark.cn"
        auth_url = f"{base_url}/auth?pr=ucpro&fr=pc&uc_param_str="

        for part_idx, chunk_data in enumerate(chunks, 1):
            chunk_size = len(chunk_data)
            _now = datetime.now(timezone.utc)
            gmt_date = f"{_days[_now.weekday()]}, {_now.day:02d} {_months[_now.month]} {_now.year} {_now.hour:02d}:{_now.minute:02d}:{_now.second:02d} GMT"

            # 3.1 获取当前分片的上传授权
            auth_meta = (
                f"PUT\n\n{mime_type}\n{gmt_date}\n"
                f"x-oss-date:{gmt_date}\n"
                f"x-oss-user-agent:aliyun-sdk-js/6.China6.18.2 Chrome 120.0.0.0 on Windows 10.0\n"
                f"/{bucket}/{obj_key}?partNumber={part_idx}&uploadId={upload_id}"
            )
            auth_payload = {
                "auth_info": auth_info,
                "auth_meta": auth_meta,
                "task_id": task_id,
                "upload_id": upload_id
            }
            a_data = {}
            for a_attempt in range(1, 4):
                try:
                    a_resp = self.session.post(auth_url, headers=headers, json=auth_payload, timeout=45)
                    a_data = a_resp.json()
                    break
                except Exception as ae:
                    if a_attempt == 3:
                        raise RuntimeError(f"获取分片{part_idx}上传授权网络超时: {ae}")
                    time.sleep(1.0 * a_attempt)

            if a_data.get("code") != 0:
                raise RuntimeError(f"获取分片{part_idx}上传授权失败: {a_data.get('message')}")

            ad = a_data.get("data", {})
            auth_key = ad.get("auth_key", "")
            upload_url_from_auth = ad.get("upload_url") or ad.get("url")
            transfer_url_from_pre = d.get("transfer_url", "")
            raw_target_url = upload_url_from_auth or transfer_url_from_pre

            def _build_oss_part_url(scheme: str = "https") -> str:
                if raw_target_url:
                    t_url = raw_target_url
                    if "://" in t_url:
                        t_url = f"{scheme}://" + t_url.split("://", 1)[1]
                    else:
                        t_url = f"{scheme}://{t_url}"
                    parsed = urlparse(t_url)
                    if parsed.netloc == "pds.quark.cn" and bucket:
                        t_url = urlunparse(parsed._replace(netloc=public_domain))
                    if "uploadId=" not in t_url:
                        sep = "&" if "?" in t_url else "?"
                        return f"{t_url}{sep}partNumber={part_idx}&uploadId={upload_id}"
                    if "partNumber=" in t_url:
                        t_url = re.sub(r'partNumber=\d+', f'partNumber={part_idx}', t_url)
                    return t_url
                return f"{scheme}://{public_domain}/{obj_key}?partNumber={part_idx}&uploadId={upload_id}"

            oss_url_https = _build_oss_part_url("https")
            oss_url_http = _build_oss_part_url("http")

            u_headers = {
                "User-Agent": headers["User-Agent"],
                "Content-Type": mime_type,
                "Content-Length": str(chunk_size),
                "Authorization": auth_key,
                "x-oss-date": gmt_date,
                "x-oss-user-agent": "aliyun-sdk-js/6.China6.18.2 Chrome 120.0.0.0 on Windows 10.0"
            }

            # 4. 执行当前分片的 PUT 上传 (带 3 次容灾重试)
            cur_etag = None
            for attempt in range(1, 4):
                try:
                    cur_url = oss_url_https if attempt != 2 else oss_url_http
                    u_resp = self.session.put(cur_url, headers=u_headers, data=chunk_data, timeout=(30, 180))
                    if u_resp.status_code in [200, 201]:
                        cur_etag = u_resp.headers.get("ETag", "").replace('"', '')
                        break
                    time.sleep(1.0)
                except Exception as up_ex:
                    if attempt == 3:
                        raise RuntimeError(f"OSS 分片{part_idx}上传失败: {up_ex}")
                    time.sleep(1.0)

            if not cur_etag:
                raise RuntimeError(f"OSS 分片{part_idx}上传未获取到 ETag")

            part_etags.append((part_idx, cur_etag))

        # 5. 合并分片 (CompleteMultipartUpload) - 夸克网盘非秒传文件必须的 OSS 标准合并协议
        part_xml_items = "\n".join([
            f'  <Part>\n    <PartNumber>{p_num}</PartNumber>\n    <ETag>"{p_etag}"</ETag>\n  </Part>'
            for p_num, p_etag in part_etags
        ])
        xml_body = (
            f'<?xml version="1.0" encoding="UTF-8"?>\n'
            f'<CompleteMultipartUpload>\n'
            f'{part_xml_items}\n'
            f'</CompleteMultipartUpload>'
        )
        xml_bytes = xml_body.encode('utf-8')
        content_md5 = base64.b64encode(hashlib.md5(xml_bytes).digest()).decode('utf-8')

        # 为 POST 合并分片获取 OSS 签名授权
        _now_m = datetime.now(timezone.utc)
        gmt_date_m = f"{_days[_now_m.weekday()]}, {_now_m.day:02d} {_months[_now_m.month]} {_now_m.year} {_now_m.hour:02d}:{_now_m.minute:02d}:{_now_m.second:02d} GMT"
        post_resource = f"/{bucket}/{obj_key}?uploadId={upload_id}"
        oss_headers = (
            f"x-oss-date:{gmt_date_m}\n"
            f"x-oss-user-agent:aliyun-sdk-js/6.China6.18.2 Chrome 120.0.0.0 on Windows 10.0\n"
        )
        if b64_callback:
            oss_headers = f"x-oss-callback:{b64_callback}\n" + oss_headers

        post_auth_meta = (
            f"POST\n"
            f"{content_md5}\n"
            f"application/xml\n"
            f"{gmt_date_m}\n"
            f"{oss_headers}"
            f"{post_resource}"
        )
        post_auth_payload = {
            "auth_info": auth_info,
            "auth_meta": post_auth_meta,
            "task_id": task_id,
            "upload_id": upload_id
        }
        pa_resp = self.session.post(auth_url, headers=headers, json=post_auth_payload, timeout=20)
        pa_data = pa_resp.json()
        if pa_data.get("code") != 0:
            raise RuntimeError(f"夸克获取合并授权失败: {pa_data.get('message')}")

        post_auth_key = pa_data.get("data", {}).get("auth_key", "")

        # 发送合并请求到 OSS
        complete_url_https = f"https://{public_domain}/{obj_key}?uploadId={upload_id}"
        complete_url_http = f"http://{public_domain}/{obj_key}?uploadId={upload_id}"
        c_headers = {
            "User-Agent": headers["User-Agent"],
            "Content-Type": "application/xml",
            "Content-Length": str(len(xml_bytes)),
            "Content-MD5": content_md5,
            "Authorization": post_auth_key,
            "x-oss-date": gmt_date_m,
            "x-oss-user-agent": "aliyun-sdk-js/6.China6.18.2 Chrome 120.0.0.0 on Windows 10.0"
        }
        if b64_callback:
            c_headers["x-oss-callback"] = b64_callback

        merge_success = False
        for m_attempt in range(1, 4):
            try:
                c_url = complete_url_https if m_attempt != 2 else complete_url_http
                c_resp = self.session.post(c_url, headers=c_headers, data=xml_bytes, timeout=(30, 90))
                if c_resp.status_code in [200, 201]:
                    merge_success = True
                    break
                time.sleep(1.0)
            except Exception:
                time.sleep(1.0)

        if not merge_success:
            raise RuntimeError("夸克 OSS 分片合并失败")

        # 6. 上传完成回调与完成确认 (Finish)
        fin_url = f"{base_url}/finish?pr=ucpro&fr=pc&uc_param_str="
        fin_payload = {
            "upload_id": upload_id,
            "task_id": task_id,
            "obj_key": obj_key,
            "file_name": filename,
            "pdir_fid": parent_fid,
            "md5": file_md5,
            "sha1": file_sha1,
            "file_size": file_size,
            "size": file_size,
            "format_type": "other"
        }
        for f_attempt in range(1, 4):
            if f_attempt > 1:
                time.sleep(0.8 * f_attempt)
            f_resp = self.session.post(fin_url, headers=headers, json=fin_payload, timeout=30)
            f_data = f_resp.json()
            if f_data.get("code") == 0:
                fid = f_data.get("data", {}).get("fid") or f_data.get("data", {}).get("file_id")
                if fid:
                    return fid
            err_m = f_data.get("message", "未知错误")
            if f_attempt == 3:
                raise RuntimeError(f"夸克完成确认失败: {err_m}")


class ILanZouClient:
    """蓝奏云优享版 (ilanzou.com) 原生直连客户端 (线程安全，流式分页，支持账密自动登录续期)"""

    SECRET = b"lanZouY-disk-app"
    DEV_VERSION = "125"
    SITE_URL = "https://www.ilanzou.com"
    USER_AGENT = (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36"
    )

    def __init__(
        self,
        username: str = "",
        password: str = "",
        api_base: str = "https://api.ilanzou.com",
        token: str = "",
        uuid: str = "",
    ):
        self.username = (username or "").strip()
        self.password = (password or "").strip()
        self.api_base = (api_base or "https://api.ilanzou.com").strip().rstrip("/")
        self.token = (token or "").strip()
        self.uuid = (uuid or "").strip()
        self.user_id = ""
        self.account = ""
        self._auth_lock = threading.Lock()
        self._local = threading.local()

    def _get_session(self) -> requests.Session:
        sess = getattr(self._local, "session", None)
        if sess is None:
            sess = requests.Session()
            self._local.session = sess
        return sess

    def _headers(self) -> dict:
        return {
            "Origin": self.SITE_URL,
            "Referer": f"{self.SITE_URL}/",
            "User-Agent": self.USER_AGENT,
            "Accept": "application/json, text/plain, */*",
            "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
        }

    def _build_query(self, proved: bool = True, extra_params: dict = None) -> tuple[str, int]:
        ts_ms = int(time.time() * 1000)
        ts_enc = _aes128_ecb_encrypt_hex(str(ts_ms), self.SECRET)
        pairs = [
            ("uuid", self.uuid),
            ("devType", "6"),
            ("devCode", self.uuid),
            ("devModel", "chrome"),
            ("devVersion", self.DEV_VERSION),
            ("appVersion", ""),
            ("timestamp", ts_enc),
        ]
        if proved:
            pairs.append(("appToken", self.token))
        pairs.append(("extra", "2"))
        if extra_params:
            for k, v in extra_params.items():
                pairs.append((str(k), str(v)))
        query = "&".join(f"{quote(k, safe='')}={quote(v, safe='')}" for k, v in pairs)
        return query, ts_ms

    def _ensure_uuid(self):
        if self.uuid:
            return
        with self._auth_lock:
            if self.uuid:
                return
            sess = self._get_session()
            query, _ = self._build_query(proved=False)
            resp = sess.get(f"{self.api_base}/unproved/getUuid?{query}", headers=self._headers(), timeout=20)
            data = resp.json()
            if data.get("code") != 200 or not data.get("uuid"):
                raise RuntimeError(f"获取蓝奏云优享版 UUID 失败: {data}")
            self.uuid = str(data["uuid"])

    def _login_locked(self) -> str:
        if not self.username or not self.password:
            raise RuntimeError("未配置蓝奏云优享版账号或密码，且当前 appToken 已失效。")
        sess = self._get_session()
        if not self.uuid:
            query_u, _ = self._build_query(proved=False)
            resp_u = sess.get(f"{self.api_base}/unproved/getUuid?{query_u}", headers=self._headers(), timeout=20)
            du = resp_u.json()
            if du.get("code") == 200 and du.get("uuid"):
                self.uuid = str(du["uuid"])

        query, _ = self._build_query(proved=False)
        headers = self._headers()
        headers["Content-Type"] = "application/json;charset=UTF-8"
        resp = sess.post(
            f"{self.api_base}/unproved/login?{query}",
            headers=headers,
            json={"loginName": self.username, "loginPwd": self.password},
            timeout=25,
        )
        data = resp.json()
        if data.get("code") != 200:
            raise RuntimeError(f"蓝奏云优享版登录失败 ({data.get('code')}): {data.get('msg')}")
        app_token = (data.get("data") or {}).get("appToken", "")
        if not app_token:
            raise RuntimeError(f"蓝奏云优享版登录未返回 appToken: {data}")
        self.token = str(app_token)
        return self.token

    def _fetch_account_map(self):
        data = self._request("/proved/user/account/map", method="GET", proved=True)
        m = data.get("map") or data.get("data") or {}
        uid = str(m.get("userId") or "")
        if not uid:
            raise RuntimeError(f"未获取到蓝奏云优享版 userId: {data}")
        self.user_id = uid
        self.account = str(m.get("account") or self.username or "")

    def get_token(self, force: bool = False) -> str:
        self._ensure_uuid()
        with self._auth_lock:
            if force or not self.token:
                self._login_locked()
        if force or not self.user_id:
            self._fetch_account_map()
        return self.token

    def _request(
        self,
        pathname: str,
        method: str = "GET",
        proved: bool = True,
        extra_params: dict = None,
        json_body: dict = None,
        timeout: int = 35,
    ) -> dict:
        self._ensure_uuid()
        if proved and not self.token:
            with self._auth_lock:
                if not self.token:
                    self._login_locked()

        last_err = None
        sess = self._get_session()
        auth_refreshed = False

        for attempt in range(1, 5):
            token_before = self.token
            query, _ = self._build_query(proved=proved, extra_params=extra_params)
            url = f"{self.api_base}{pathname}?{query}"
            headers = self._headers()
            if json_body is not None:
                headers["Content-Type"] = "application/json;charset=UTF-8"

            try:
                resp = sess.request(method, url, headers=headers, json=json_body, timeout=timeout)
                if resp.status_code >= 500:
                    raise RuntimeError(f"HTTP {resp.status_code}")
                data = resp.json()
            except Exception as e:
                last_err = e
                time.sleep(min(4.0, 1.0 * attempt))
                continue

            code = data.get("code")
            if code == 200:
                return data

            msg = data.get("msg", "未知错误")
            if proved and code in (-1, -2) and not auth_refreshed:
                auth_refreshed = True
                with self._auth_lock:
                    if self.token == token_before or not self.token:
                        self._login_locked()
                continue

            last_err = RuntimeError(f"接口 {pathname} 失败 ({code}): {msg}")
            if code in (429, 500, 502, 503):
                time.sleep(min(5.0, 1.5 * attempt))
                continue
            break

        raise RuntimeError(f"蓝奏云优享版请求失败 ({pathname}): {last_err}")

    def _list_folder_page(self, folder_id: str, offset: int = 1, limit: int = 60) -> dict:
        return self._request(
            "/proved/record/file/list",
            method="GET",
            proved=True,
            extra_params={"offset": offset, "limit": limit, "folderId": folder_id, "type": 0},
            timeout=35,
        )

    def resolve_folder_id(self, root_path: str) -> str:
        clean = "/" + "/".join(p for p in (root_path or "/").split("/") if p)
        if clean == "/":
            return "0"
        curr_fid = "0"
        for part in [p for p in clean.split("/") if p]:
            found_fid = None
            offset = 1
            while True:
                data = self._list_folder_page(curr_fid, offset=offset, limit=60)
                items = data.get("list") or []
                for item in items:
                    if item.get("fileType") == 2 and (item.get("folderName") or "").strip() == part:
                        found_fid = str(item.get("folderId"))
                        break
                if found_fid is not None:
                    break
                total_page = int(data.get("totalPage") or 0)
                resp_offset = int(data.get("offset") or offset)
                if not items or (total_page > 0 and resp_offset >= total_page) or (total_page == 0 and len(items) < 60):
                    break
                offset += 1
            if found_fid is None:
                raise RuntimeError(f"蓝奏云优享版中未找到目录: {clean} (缺失节点: {part})")
            curr_fid = found_fid
        return curr_fid

    def resolve_file_id_by_path(self, full_path: str) -> str:
        parts = [p for p in (full_path or "").split("/") if p]
        if not parts:
            raise RuntimeError(f"无效文件路径: {full_path}")
        parent_path = "/" + "/".join(parts[:-1]) if len(parts) > 1 else "/"
        target_name = parts[-1]
        parent_fid = self.resolve_folder_id(parent_path)
        offset = 1
        while True:
            data = self._list_folder_page(parent_fid, offset=offset, limit=60)
            items = data.get("list") or []
            for item in items:
                if item.get("fileType") != 2 and (item.get("fileName") or "").strip() == target_name:
                    fid = item.get("fileId")
                    if fid:
                        return str(fid)
            total_page = int(data.get("totalPage") or 0)
            resp_offset = int(data.get("offset") or offset)
            if not items or (total_page > 0 and resp_offset >= total_page) or (total_page == 0 and len(items) < 60):
                break
            offset += 1
        raise RuntimeError(f"蓝奏云优享版中未找到文件 (object not found): {full_path}")

    def download_file(self, full_path: str, file_id: str = "") -> bytes:
        """通过蓝奏云优享版 /unproved/file/redirect 获取 302 直链并流式下载文件字节"""
        if not self.token or not self.user_id:
            self.get_token()

        resolved_id = str(file_id or "").strip()
        if not resolved_id:
            resolved_id = self.resolve_file_id_by_path(full_path)

        last_err = None
        sess = self._get_session()
        dl_headers = {
            "User-Agent": self.USER_AGENT,
            "Accept": "*/*",
            "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
            "Referer": f"{self.SITE_URL}/",
        }

        for attempt in range(1, 4):
            try:
                token_before = self.token
                ts_ms = int(time.time() * 1000)
                ts_enc = _aes128_ecb_encrypt_hex(str(ts_ms), self.SECRET)
                dl_id_enc = _aes128_ecb_encrypt_hex(f"{resolved_id}|{self.user_id}", self.SECRET)
                auth_enc = _aes128_ecb_encrypt_hex(f"{resolved_id}|{ts_ms}", self.SECRET)

                pairs = [
                    ("uuid", self.uuid),
                    ("devType", "6"),
                    ("devCode", self.uuid),
                    ("devModel", "chrome"),
                    ("devVersion", self.DEV_VERSION),
                    ("appVersion", ""),
                    ("timestamp", ts_enc),
                    ("appToken", self.token),
                    ("enable", "0"),
                    ("downloadId", dl_id_enc),
                    ("auth", auth_enc),
                ]
                query = "&".join(f"{quote(k, safe='')}={quote(v, safe='')}" for k, v in pairs)
                redirect_url = f"{self.api_base}/unproved/file/redirect?{query}"

                r_resp = sess.get(redirect_url, headers=dl_headers, allow_redirects=False, timeout=30)
                if r_resp.status_code not in (301, 302, 303, 307, 308):
                    err_msg = f"HTTP {r_resp.status_code}"
                    try:
                        j = r_resp.json()
                        if j.get("code") in (-1, -2) and attempt < 3:
                            with self._auth_lock:
                                if self.token == token_before or not self.token:
                                    self._login_locked()
                            continue
                        err_msg = f"code={j.get('code')}, msg={j.get('msg')}"
                    except Exception:
                        pass
                    raise RuntimeError(f"直链重定向失败 ({err_msg})")

                real_url = r_resp.headers.get("Location") or r_resp.headers.get("location")
                if not real_url:
                    raise RuntimeError("302 响应未包含 Location 直链")

                with sess.get(real_url, headers=dl_headers, timeout=(20, 120), stream=True) as dl_resp:
                    if dl_resp.status_code != 200:
                        raise RuntimeError(f"直链下载 HTTP {dl_resp.status_code}")
                    ctype = (dl_resp.headers.get("Content-Type") or "").lower()
                    buf = bytearray()
                    for chunk in dl_resp.iter_content(chunk_size=1024 * 1024):
                        if chunk:
                            buf.extend(chunk)
                    if not buf:
                        raise RuntimeError("HTTP 200 空内容(0字节)")
                    if "application/json" in ctype and len(buf) < 2048:
                        try:
                            j_err = json.loads(buf.decode("utf-8", errors="ignore"))
                            if isinstance(j_err, dict) and j_err.get("code") not in (None, 200, 0):
                                raise RuntimeError(f"直链返回错误 JSON: {j_err}")
                        except ValueError:
                            pass
                    return bytes(buf)
            except Exception as e:
                last_err = e
                if "object not found" in str(e).lower():
                    break
                if attempt < 3:
                    time.sleep(2.0 * attempt)

        raise RuntimeError(f"直连下载重试 3 次均失败 ({full_path}): {last_err}")

    def list_files(
        self,
        root_path: str = "/",
        completed_dirs: set = None,
        on_dir_scanned=None,
        scan_concurrency: int = 4,
        stop_event: threading.Event = None,
        sync_all_files: bool = False,
    ):
        """流式分页并发遍历蓝奏云优享版目录树（每拉回 1 页立即投递搬运，避免超大目录超时）"""
        if not self.token or not self.user_id:
            self.get_token()

        norm_root = "/" + "/".join(p for p in (root_path or "/").split("/") if p)
        start_fid = self.resolve_folder_id(norm_root)

        dirs_queue = collections.deque([(norm_root, start_fid, 0)])
        completed_set = set(completed_dirs or [])
        queue_lock = threading.Lock()
        active_or_queued_dirs = [1]
        skipped_dirs_count = [0]
        result_queue = queue.Queue(maxsize=2000)
        internal_stop = threading.Event()

        def _should_stop() -> bool:
            return internal_stop.is_set() or (stop_event is not None and stop_event.is_set())

        def _put_result(item_tuple) -> bool:
            while not _should_stop():
                try:
                    result_queue.put(item_tuple, timeout=0.5)
                    return True
                except queue.Full:
                    continue
            return False

        def _scanner_worker():
            while not _should_stop():
                curr_dir = None
                curr_fid = "0"
                depth = 0
                with queue_lock:
                    if dirs_queue:
                        curr_dir, curr_fid, depth = dirs_queue.popleft()
                    elif active_or_queued_dirs[0] <= 0:
                        break
                if curr_dir is None:
                    time.sleep(0.05)
                    continue

                dir_has_subdirs = False
                dir_book_count = 0
                dir_scan_ok = True
                was_skipped = False

                try:
                    if depth > 30:
                        dir_scan_ok = False
                    elif completed_set and curr_dir in completed_set:
                        was_skipped = True
                        with queue_lock:
                            skipped_dirs_count[0] += 1
                            cnt = skipped_dirs_count[0]
                        if cnt == 1 or cnt % 200 == 0:
                            logger.info(f"【0请求极速跳过】已跳过 {cnt} 个已全量归档末端目录 (当前: {curr_dir})")
                    else:
                        offset = 1
                        limit = 60
                        while not _should_stop():
                            try:
                                data = self._list_folder_page(curr_fid, offset=offset, limit=limit)
                            except Exception as le:
                                logger.warning(f"扫描目录失败 ({curr_dir}, offset={offset}): {le}")
                                dir_scan_ok = False
                                break

                            items = data.get("list") or []
                            if not items:
                                break

                            new_subdirs = []
                            for item in items:
                                if item.get("fileType") == 2:
                                    name = (item.get("folderName") or "").strip()
                                    sub_fid = item.get("folderId")
                                    if name and sub_fid is not None and not name.startswith("."):
                                        dir_has_subdirs = True
                                        sub = f"{curr_dir}/{name}" if curr_dir != "/" else f"/{name}"
                                        new_subdirs.append((sub, str(sub_fid), depth + 1))
                                else:
                                    name = (item.get("fileName") or "").strip()
                                    file_id = item.get("fileId")
                                    if not name or file_id is None:
                                        continue
                                    sub = f"{curr_dir}/{name}" if curr_dir != "/" else f"/{name}"
                                    if sync_all_files or name.lower().endswith(BOOK_EXTENSIONS):
                                        dir_book_count += 1
                                        file_size_bytes = int(item.get("fileSize") or 0) * 1024
                                        if not _put_result((
                                            "FILE",
                                            {
                                                "name": name,
                                                "full_path": sub,
                                                "size": file_size_bytes,
                                                "dir_path": curr_dir,
                                                "file_id": str(file_id),
                                            },
                                        )):
                                            dir_scan_ok = False
                                            break

                            if new_subdirs:
                                with queue_lock:
                                    dirs_queue.extend(new_subdirs)
                                    active_or_queued_dirs[0] += len(new_subdirs)

                            if _should_stop() or not dir_scan_ok:
                                dir_scan_ok = False
                                break

                            total_page = int(data.get("totalPage") or 0)
                            resp_offset = int(data.get("offset") or offset)
                            if (total_page > 0 and resp_offset >= total_page) or (total_page == 0 and len(items) < limit):
                                break
                            offset += 1
                            time.sleep(0.05)

                        if not was_skipped and not _should_stop():
                            _put_result(("DIR_DONE", curr_dir, dir_book_count, dir_has_subdirs, dir_scan_ok))
                finally:
                    with queue_lock:
                        active_or_queued_dirs[0] -= 1
                        if active_or_queued_dirs[0] <= 0:
                            try:
                                result_queue.put_nowait(("ALL_DONE",))
                            except queue.Full:
                                pass

        worker_num = max(1, min(4, scan_concurrency))
        scanners = []
        for _ in range(worker_num):
            t = threading.Thread(target=_scanner_worker, daemon=True)
            t.start()
            scanners.append(t)

        try:
            while not _should_stop():
                try:
                    msg = result_queue.get(timeout=0.5)
                except queue.Empty:
                    if all(not t.is_alive() for t in scanners) and result_queue.empty():
                        break
                    continue

                kind = msg[0]
                if kind == "ALL_DONE":
                    if skipped_dirs_count[0] > 0:
                        logger.info(f"【目录跳过汇总】本轮扫描共跳过 {skipped_dirs_count[0]} 个已完结末端目录。")
                    break
                elif kind == "DIR_DONE":
                    if on_dir_scanned is not None and not _should_stop():
                        _, d_path, b_cnt, has_sub, s_ok = msg
                        on_dir_scanned(d_path, b_cnt, has_sub, s_ok)
                elif kind == "FILE":
                    yield msg[1]
        finally:
            internal_stop.set()
            try:
                while not result_queue.empty():
                    result_queue.get_nowait()
            except Exception:
                pass
            for t in scanners:
                t.join(timeout=3.0)


class QuarkBucketManager:
    """两级分桶 (01/001 ~ 100/100，每桶最大 3000 本，线程安全)"""
    def __init__(self, parent_dir: str = "/蓝奏云收录", bucket_size: int = 3000, initial_state: dict = None):
        self.parent_dir = parent_dir.rstrip("/")
        self.bucket_size = bucket_size
        self.level1_idx = 1
        self.level2_idx = 1
        self.current_count = 0
        self.current_fid = None
        self.parent_fid = None
        self.level1_fid = None

        if initial_state and isinstance(initial_state, dict):
            if initial_state.get("parent_dir") == self.parent_dir:
                self.level1_idx = initial_state.get("level1_idx", 1)
                self.level2_idx = initial_state.get("level2_idx", 1)
                self.current_count = initial_state.get("current_file_count", 0)
                self.current_fid = initial_state.get("current_folder_fid")
                self.parent_fid = initial_state.get("parent_fid")
                self.level1_fid = initial_state.get("level1_fid")

    def export_state(self):
        return {
            "parent_dir": self.parent_dir,
            "level1_idx": self.level1_idx,
            "level2_idx": self.level2_idx,
            "current_file_count": self.current_count,
            "current_folder_fid": self.current_fid,
            "parent_fid": self.parent_fid,
            "level1_fid": self.level1_fid
        }

    def get_or_create_bucket_fid(self, client: QuarkClient, cookie: str):
        if self.current_count >= self.bucket_size:
            logger.info(f"当前桶满 {self.current_count} 本，轮转下一分桶...")
            self.level2_idx += 1
            if self.level2_idx > 100:
                self.level1_idx += 1
                self.level2_idx = 1
                self.level1_fid = None
            self.current_fid = None
            self.current_count = 0

        if not self.parent_fid:
            self.parent_fid = client.resolve_path(self.parent_dir, cookie, create=True)

        l1_name = f"{self.level1_idx:02d}"
        if not self.level1_fid:
            fid = client.find_fid_in_parent(self.parent_fid, l1_name, cookie, folder_only=True)
            self.level1_fid = fid if fid else client.mkdir(self.parent_fid, l1_name, cookie)

        l2_name = f"{self.level2_idx:03d}"
        if not self.current_fid:
            fid = client.find_fid_in_parent(self.level1_fid, l2_name, cookie, folder_only=True)
            self.current_fid = fid if fid else client.mkdir(self.level1_fid, l2_name, cookie)

        return self.current_fid


class SyncCheckpointManager:
    """断点与故障记录管理 (线程安全原子写入)"""
    def __init__(self, path: str = CHECKPOINT_FILE):
        self.path = path
        self._lock = threading.Lock()
        self.data = {
            "status": "IDLE",
            "nickname": "",
            "last_success_title": "",
            "last_success_path": "",
            "completed_dirs": [],
            "total_synced_books": 0,
            "bucket_state": {
                "parent_dir": "/蓝奏云收录",
                "level1_idx": 1,
                "level2_idx": 1,
                "current_file_count": 0
            }
        }
        self.load()

    def load(self):
        if os.path.exists(self.path):
            try:
                with open(self.path, "r", encoding="utf-8") as f:
                    d = json.load(f)
                    if isinstance(d, dict):
                        self.data.update(d)
            except Exception:
                pass

    def _save_unlocked(self):
        try:
            abs_path = os.path.abspath(self.path)
            os.makedirs(os.path.dirname(abs_path), exist_ok=True)
            tmp_path = abs_path + ".tmp"
            with open(tmp_path, "w", encoding="utf-8") as f:
                json.dump(self.data, f, ensure_ascii=False, indent=2)
            os.replace(tmp_path, abs_path)
        except Exception as e:
            logger.warning(f"保存断点失败: {e}")

    def save(self):
        with self._lock:
            self._save_unlocked()

    def record_success(self, title: str, full_path: str, bucket_mgr: QuarkBucketManager, increment: int = 1):
        with self._lock:
            self.data["status"] = "RUNNING"
            self.data["last_success_title"] = title
            self.data["last_success_path"] = full_path
            self.data["total_synced_books"] = self.data.get("total_synced_books", 0) + increment
            self.data["bucket_state"] = bucket_mgr.export_state()
            self._save_unlocked()

    def mark_dirs_completed(self, dir_paths: list):
        with self._lock:
            if "completed_dirs" not in self.data or not isinstance(self.data["completed_dirs"], list):
                self.data["completed_dirs"] = []
            cur_set = set(self.data["completed_dirs"])
            changed = False
            for p in dir_paths:
                if p and p not in cur_set:
                    self.data["completed_dirs"].append(p)
                    cur_set.add(p)
                    changed = True
            if changed:
                self._save_unlocked()


MAX_SHARD_SIZE = int(os.environ.get("SYNC_MAX_SHARD_MB", "20")) * 1024 * 1024  # 默认单卷 20MB，远低于 GitHub 100MB 限制

class IndexRecorder:
    """实时索引记录器 (支持持续流式高压缩、20MB 自动分卷滚动存储、清单维护与历史数据无损继承合卷)"""
    def __init__(self, data_dir_or_file: str = "data", max_shard_size: int = MAX_SHARD_SIZE):
        if os.path.isfile(data_dir_or_file) or data_dir_or_file.endswith(".gz") or data_dir_or_file.endswith(".jsonl"):
            self.data_dir = os.path.dirname(os.path.abspath(data_dir_or_file))
        else:
            self.data_dir = os.path.abspath(data_dir_or_file)
        self.max_shard_size = max_shard_size
        self.manifest_path = os.path.join(self.data_dir, "index_manifest.json")
        self._lock = threading.Lock()
        self._write_count = 0
        self._writer = None
        self._writer_path = None
        os.makedirs(self.data_dir, exist_ok=True)
        self._init_shards_and_manifest()
        atexit.register(self.close)

    def _init_shards_and_manifest(self):
        """初始化分卷状态并自动将历史单文件升级为分卷体系"""
        legacy_uncompressed = os.path.join(self.data_dir, "synced_index.jsonl")
        legacy_single_gz = os.path.join(self.data_dir, "synced_index.jsonl.gz")
        part1_gz = os.path.join(self.data_dir, "synced_index_001.jsonl.gz")

        # 1. 如果存在旧的未压缩单文件，先压缩升级
        if os.path.exists(legacy_uncompressed) and os.path.getsize(legacy_uncompressed) > 0:
            try:
                logger.info(f"检测到历史未压缩索引: {legacy_uncompressed}，正在压缩升级为 Part 1 分卷...")
                tmp_gz = part1_gz + ".tmp"
                with open(legacy_uncompressed, "r", encoding="utf-8", errors="ignore") as in_f, \
                     gzip.open(tmp_gz, "wt", encoding="utf-8") as out_gf:
                    for line in in_f:
                        l = line.strip()
                        if l:
                            out_gf.write(l + "\n")
                if os.path.exists(part1_gz):
                    os.remove(part1_gz)
                os.replace(tmp_gz, part1_gz)
                os.remove(legacy_uncompressed)
                logger.info("未压缩历史索引已成功升级为 synced_index_001.jsonl.gz 并清理原文件。")
            except Exception as e:
                logger.warning(f"历史索引压缩升级异常: {e}")

        # 2. 如果存在旧的单个 synced_index.jsonl.gz，平滑升级为 synced_index_001.jsonl.gz
        if os.path.exists(legacy_single_gz) and not os.path.exists(part1_gz):
            try:
                os.replace(legacy_single_gz, part1_gz)
                logger.info("已将旧版单一压缩索引自动平滑归档为首卷: synced_index_001.jsonl.gz")
            except Exception as e:
                logger.warning(f"归档迁移失败: {e}")

        # 3. 扫描已有的分卷
        self.parts = self._scan_existing_parts()
        if not self.parts:
            self.parts = ["synced_index_001.jsonl.gz"]

        self._save_manifest()

        # 4. 自动检测历史多分卷是否虚胖并进行紧凑瘦身合卷
        if len(self.parts) > 1:
            try:
                self.compact_shards(force=False)
            except Exception as ce:
                logger.warning(f"历史分卷自动紧凑优化异常: {ce}")

    def _scan_existing_parts(self) -> list:
        found = []
        if os.path.exists(self.data_dir):
            for fname in sorted(os.listdir(self.data_dir)):
                if fname.startswith("synced_index_") and fname.endswith(".jsonl.gz"):
                    found.append(fname)
        if not found and os.path.exists(os.path.join(self.data_dir, "synced_index.jsonl.gz")):
            found.append("synced_index.jsonl.gz")
        return sorted(found)

    def _get_current_part_path(self) -> str:
        current_name = self.parts[-1]
        return os.path.join(self.data_dir, current_name)

    def _ensure_open_writer(self):
        curr_path = self._get_current_part_path()
        if self._writer is None or self._writer_path != curr_path:
            if self._writer is not None:
                try:
                    self._writer.flush()
                    self._writer.close()
                except Exception:
                    pass
            mode = "at" if (os.path.exists(curr_path) and os.path.getsize(curr_path) > 0) else "wt"
            self._writer = gzip.open(curr_path, mode, encoding="utf-8")
            self._writer_path = curr_path

    def _rotate_to_next_shard(self):
        """当当前分卷文件达到 20MB 时，自动封存并滚动开启下一个序号的分卷"""
        if self._writer is not None:
            try:
                self._writer.flush()
                self._writer.close()
            except Exception:
                pass
            self._writer = None
            self._writer_path = None

        curr_part_num = len(self.parts)
        m = re.search(r'(\d+)', self.parts[-1])
        if m:
            curr_part_num = int(m.group(1))
        next_part_num = curr_part_num + 1
        next_part_name = f"synced_index_{next_part_num:03d}.jsonl.gz"
        self.parts.append(next_part_name)
        logger.info(f"【分卷自动滚动】上一分卷已满 20MB 完美封卷！自动开启新分卷: {next_part_name}")
        self._save_manifest()

    def _save_manifest(self):
        if not os.path.exists(self.data_dir):
            return
        try:
            manifest_data = {
                "version": 1,
                "parts": self.parts,
                "part_count": len(self.parts),
                "updated_at": int(time.time())
            }
            tmp_m = self.manifest_path + ".tmp"
            with open(tmp_m, "w", encoding="utf-8") as f:
                json.dump(manifest_data, f, ensure_ascii=False, indent=2)
            os.replace(tmp_m, self.manifest_path)
        except Exception as e:
            logger.warning(f"保存索引分卷清单失败: {e}")

    def record(self, title: str, fid: str, format_type: str = "txt", path: str = ""):
        payload = {
            "title": title,
            "fid": fid,
            "format": format_type,
            "t": int(time.time())
        }
        if path:
            payload["path"] = path
        line = json.dumps(payload, ensure_ascii=False) + "\n"

        with self._lock:
            self._ensure_open_writer()
            self._writer.write(line)
            self._write_count += 1

            # 每 50 本刷新一次底层压缩流并评估当前卷文件体积
            if self._write_count % 50 == 0:
                self._writer.flush()
                curr_path = self._get_current_part_path()
                if os.path.exists(curr_path) and os.path.getsize(curr_path) >= self.max_shard_size:
                    self._rotate_to_next_shard()
                    self._ensure_open_writer()

            if self._write_count % 200 == 0:
                self._save_manifest()

    def flush(self):
        with self._lock:
            if self._writer is not None:
                try:
                    self._writer.flush()
                except Exception:
                    pass

    def close(self):
        with self._lock:
            if self._writer is not None:
                try:
                    self._writer.flush()
                    self._writer.close()
                except Exception as e:
                    logger.warning(f"关闭索引分卷写入器异常: {e}")
                finally:
                    self._writer = None
                    self._writer_path = None
            self._save_manifest()

    def compact_shards(self, force: bool = False) -> bool:
        """深度整理并重压缩所有历史索引分卷：
        消除每次单行追加导致的 Gzip 成员头虚胖膨胀，自动合并去重并紧凑流式重压缩；
        若体积未达 20MB 上限则自动缩减多余分卷，实现极致瘦身与清理。
        """
        with self._lock:
            if self._writer is not None:
                try:
                    self._writer.flush()
                    self._writer.close()
                except Exception:
                    pass
                self._writer = None
                self._writer_path = None

            all_parts = self._scan_existing_parts()
            if not all_parts:
                return False

            if not force:
                if len(all_parts) <= 1:
                    return False

                # 智能密度探测：判断已有的多卷是否真正属于旧版单行追加导致的低密度虚胖
                # 正常流式高压缩下，一个 20MB 分卷至少容纳 250,000~350,000 条记录
                # 若已封存的各分卷记录条数充足 (>= 180,000 条)，说明已是合法的高密度满卷，无需重复重写历史封卷
                has_bloated_shards = False
                for p_name in all_parts[:-1]:
                    p_full = os.path.join(self.data_dir, p_name)
                    if os.path.exists(p_full):
                        size_mb = os.path.getsize(p_full) / (1024 * 1024)
                        if size_mb >= 15:  # 接近或达到 20MB 的已封卷
                            try:
                                with gzip.open(p_full, "rb") as gf:
                                    cnt = sum(1 for _ in gf)
                                if cnt < 180000:
                                    has_bloated_shards = True
                                    break
                            except Exception:
                                has_bloated_shards = True
                                break
                        else:
                            # 未满 15MB 却不是最后一个卷，属于异常未满分卷，需要合并
                            has_bloated_shards = True
                            break

                if not has_bloated_shards:
                    return False

            logger.info(f"开始对历史索引分卷进行深度去重与流式重压缩合卷 (当前分卷数: {len(all_parts)})...")
            all_records = []
            seen_paths = set()
            seen_keys = set()
            total_raw_lines = 0

            for p_name in all_parts:
                p_full = os.path.join(self.data_dir, p_name)
                if not os.path.exists(p_full):
                    continue
                try:
                    with gzip.open(p_full, "rt", encoding="utf-8", errors="ignore") as f:
                        for line in f:
                            line = line.strip()
                            if not line:
                                continue
                            total_raw_lines += 1
                            try:
                                d = json.loads(line)
                                p = d.get("path")
                                t = d.get("title")
                                fid = d.get("fid")
                                if p:
                                    if p in seen_paths:
                                        continue
                                    seen_paths.add(p)
                                elif t and fid:
                                    k = (t, fid)
                                    if k in seen_keys:
                                        continue
                                    seen_keys.add(k)
                                all_records.append(d)
                            except Exception:
                                pass
                except Exception as e:
                    logger.warning(f"读取分卷进行整理时异常 ({p_name}): {e}")

            if not all_records:
                logger.info("未在历史分卷中读取到有效记录，跳过压缩整理。")
                return False

            before_bytes = sum(os.path.getsize(os.path.join(self.data_dir, p)) for p in all_parts if os.path.exists(os.path.join(self.data_dir, p)))

            # 开始紧凑流式写入临时分卷
            new_parts = []
            curr_part_idx = 1
            curr_tmp_name = f"synced_index_{curr_part_idx:03d}.jsonl.gz.compact_tmp"
            curr_tmp_path = os.path.join(self.data_dir, curr_tmp_name)
            curr_gz = gzip.open(curr_tmp_path, "wt", encoding="utf-8")
            new_parts.append(f"synced_index_{curr_part_idx:03d}.jsonl.gz")

            records_in_curr_part = 0
            for rec in all_records:
                curr_gz.write(json.dumps(rec, ensure_ascii=False) + "\n")
                records_in_curr_part += 1

                if records_in_curr_part % 500 == 0:
                    curr_gz.flush()
                    if os.path.exists(curr_tmp_path) and os.path.getsize(curr_tmp_path) >= self.max_shard_size:
                        curr_gz.close()
                        curr_part_idx += 1
                        curr_tmp_name = f"synced_index_{curr_part_idx:03d}.jsonl.gz.compact_tmp"
                        curr_tmp_path = os.path.join(self.data_dir, curr_tmp_name)
                        curr_gz = gzip.open(curr_tmp_path, "wt", encoding="utf-8")
                        new_parts.append(f"synced_index_{curr_part_idx:03d}.jsonl.gz")
                        records_in_curr_part = 0

            curr_gz.close()

            # 将临时分卷替换为正式分卷
            for i, p_name in enumerate(new_parts, 1):
                tmp_p = os.path.join(self.data_dir, f"synced_index_{i:03d}.jsonl.gz.compact_tmp")
                target_p = os.path.join(self.data_dir, p_name)
                if os.path.exists(target_p):
                    os.remove(target_p)
                os.replace(tmp_p, target_p)

            # 清理已被合并的多余旧分卷
            for old_p in all_parts:
                if old_p not in new_parts:
                    old_full = os.path.join(self.data_dir, old_p)
                    try:
                        if os.path.exists(old_full):
                            os.remove(old_full)
                            logger.info(f"清理已合卷的多余旧分卷: {old_p}")
                    except Exception as e:
                        logger.warning(f"删除旧分卷失败 {old_p}: {e}")

            self.parts = new_parts
            self._save_manifest()

            after_bytes = sum(os.path.getsize(os.path.join(self.data_dir, p)) for p in self.parts if os.path.exists(os.path.join(self.data_dir, p)))
            saved_mb = (before_bytes - after_bytes) / (1024 * 1024)
            logger.info(
                f"【索引深度优化完成】原始记录: {total_raw_lines} 条 -> 去重后有效: {len(all_records)} 条 | "
                f"分卷数: {len(all_parts)} 卷 -> {len(self.parts)} 卷 | "
                f"体积: {before_bytes / (1024*1024):.2f}MB -> {after_bytes / (1024*1024):.2f}MB (节省 {saved_mb:.2f}MB)"
            )
            return True

    def load_synced_records(self) -> tuple[set, set]:
        """从所有历史分卷台账中深度聚合加载已成功同步的文件路径集合与书名集合"""
        self.flush()
        paths = set()
        titles = set()
        parts = self._scan_existing_parts()

        for p_name in parts:
            p_full = os.path.join(self.data_dir, p_name)
            if not os.path.exists(p_full):
                continue
            try:
                with gzip.open(p_full, "rt", encoding="utf-8", errors="ignore") as f:
                    for line in f:
                        line = line.strip()
                        if line:
                            try:
                                d = json.loads(line)
                                p = d.get("path")
                                t = d.get("title")
                                if p:
                                    paths.add(p)
                                if t:
                                    titles.add(t)
                            except Exception:
                                pass
            except Exception as e:
                logger.warning(f"读取分卷台账 ({p_name}) 异常: {e}")

        # 兼容读取可能存在的未压缩旧数据
        legacy_p = os.path.join(self.data_dir, "synced_index.jsonl")
        if os.path.exists(legacy_p):
            try:
                with open(legacy_p, "r", encoding="utf-8", errors="ignore") as f:
                    for line in f:
                        line = line.strip()
                        if line:
                            try:
                                d = json.loads(line)
                                p = d.get("path")
                                t = d.get("title")
                                if p:
                                    paths.add(p)
                                if t:
                                    titles.add(t)
                            except Exception:
                                pass
            except Exception:
                pass

        return paths, titles

    def load_synced_titles(self) -> set:
        """从历史索引台账加载已成功同步的书籍集合"""
        _, titles = self.load_synced_records()
        return titles


class FailedBooksRecorder:
    """失败书籍台账记录器 (线程安全，支持去重记录与读取)"""
    def __init__(self, failed_path: str = FAILED_FILE):
        self.failed_path = failed_path
        self._lock = threading.Lock()
        self._recorded_paths = set()
        self._load_existing()

    def _load_existing(self):
        if os.path.exists(self.failed_path):
            try:
                with open(self.failed_path, "r", encoding="utf-8") as f:
                    for line in f:
                        line = line.strip()
                        if line:
                            try:
                                d = json.loads(line)
                                if "path" in d:
                                    self._recorded_paths.add(d["path"])
                            except Exception:
                                pass
            except Exception:
                pass

    def record(self, title: str, full_path: str, reason: str, file_id: str = ""):
        with self._lock:
            if full_path in self._recorded_paths:
                return
            self._recorded_paths.add(full_path)
            try:
                os.makedirs(os.path.dirname(os.path.abspath(self.failed_path)), exist_ok=True)
                entry = {
                    "title": title,
                    "path": full_path,
                    "reason": reason,
                    "retry_count": 0,
                    "auto_retried": False,
                    "status": "PENDING_RETRY",
                    "t": int(time.time()),
                    "time_str": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                }
                if file_id:
                    entry["file_id"] = str(file_id)
                line = json.dumps(entry, ensure_ascii=False) + "\n"
                with open(self.failed_path, "a", encoding="utf-8") as f:
                    f.write(line)
            except Exception as e:
                logger.warning(f"记录失败书籍台账异常: {e}")

    def get_recorded_paths(self) -> set:
        """获取所有已登记失败台账的文件路径集合 (线程安全拷贝)"""
        with self._lock:
            return set(self._recorded_paths)

    def get_pending_retry(self, max_items: int = 0) -> list:
        """获取等待全量收尾自动打捞的书籍 (排除确认死链与已自动打捞过的条目)"""
        pending = []
        with self._lock:
            if not os.path.exists(self.failed_path):
                return []
            try:
                with open(self.failed_path, "r", encoding="utf-8") as f:
                    for line in f:
                        line = line.strip()
                        if not line:
                            continue
                        try:
                            d = json.loads(line)
                            if (
                                d.get("status") != "DEAD_LINK"
                                and not d.get("auto_retried", False)
                                and d.get("retry_count", 0) < 2
                            ):
                                pending.append(d)
                                if max_items > 0 and len(pending) >= max_items:
                                    break
                        except Exception:
                            pass
            except Exception:
                pass
        return pending

    def update_records(self, success_paths: set, failed_updates: dict):
        """批量更新台账：移除成功的，更新重试失败的状态"""
        with self._lock:
            if not os.path.exists(self.failed_path):
                return
            remaining = []
            try:
                with open(self.failed_path, "r", encoding="utf-8") as f:
                    for line in f:
                        line = line.strip()
                        if not line:
                            continue
                        try:
                            d = json.loads(line)
                            p = d.get("path")
                            if p in success_paths:
                                continue
                            if p in failed_updates:
                                d.update(failed_updates[p])
                            remaining.append(json.dumps(d, ensure_ascii=False))
                        except Exception:
                            pass
                with open(self.failed_path, "w", encoding="utf-8") as f:
                    for r in remaining:
                        f.write(r + "\n")
                self._recorded_paths -= success_paths
            except Exception as e:
                logger.warning(f"更新失败台账异常: {e}")

    def load_all(self) -> list:
        results = []
        if os.path.exists(self.failed_path):
            try:
                with open(self.failed_path, "r", encoding="utf-8") as f:
                    for line in f:
                        line = line.strip()
                        if line:
                            try:
                                results.append(json.loads(line))
                            except Exception:
                                pass
            except Exception:
                pass
        return results

    def remove_paths(self, success_paths: set):
        self.update_records(success_paths, {})


def write_github_step_summary(res: dict):
    p = os.environ.get("GITHUB_STEP_SUMMARY")
    if not p:
        return
    try:
        lines = [
            "## 蓝奏云到专属夸克网盘批量同步报告 (多线程全速版)",
            "",
            "| 运行指标 | 统计数值 / 状态 |",
            "| :--- | :--- |",
            f"| 执行状态 | **{res.get('status')}** |",
            f"| 专属夸克网盘 | {res.get('nickname', '专属账号')} |",
            f"| 并发线程数 | **{res.get('concurrency', 10)} 线程** |",
            f"| 本批成功入库 | **{res.get('success_count', 0)}** 本 |",
            f"| 累计同步总数 | **{res.get('total_synced_books', 0)}** 本 |",
            f"| 最新断点位置 | {res.get('last_checkpoint', '无')} |",
            f"| 当前分桶位置 | `{res.get('bucket_display', '')}` |",
            f"| 失败台账登记 | **{res.get('failed_books_count', 0)}** 本 (供随时一键补漏) |"
        ]
        with open(p, "a", encoding="utf-8") as f:
            f.write("\n".join(lines) + "\n\n")
    except Exception:
        pass


def _create_source_client(
    ilanzou_user: str = "",
    ilanzou_pwd: str = "",
    ilanzou_token: str = "",
    ilanzou_uuid: str = "",
    ilanzou_path: str = "/",
    ilanzou_api: str = "https://api.ilanzou.com",
):
    """创建并校验蓝奏云优享版直连客户端"""
    if not ((ilanzou_user and ilanzou_pwd) or ilanzou_token):
        raise RuntimeError("未检测到蓝奏云优享版凭据，请配置账号密码 (ILANZOU_USERNAME + ILANZOU_PASSWORD)！")
    client = ILanZouClient(
        username=ilanzou_user,
        password=ilanzou_pwd,
        api_base=ilanzou_api,
        token=ilanzou_token,
        uuid=ilanzou_uuid,
    )
    token = client.get_token()
    if not token:
        raise RuntimeError("无法登录蓝奏云优享版，请确认账号密码或 appToken 是否正确！")
    root = "/" + "/".join(p for p in (ilanzou_path or "/").split("/") if p)
    return client, root


def execute_sync(
    quark_cookie: str,
    parent_dir: str = "/蓝奏云收录",
    bucket_size: int = 3000,
    max_books: int = 20000,
    delay: float = 0.05,
    concurrency: int = 5,
    max_seconds: int = 18000,
    full_scan: bool = False,
    ilanzou_user: str = "",
    ilanzou_pwd: str = "",
    ilanzou_token: str = "",
    ilanzou_uuid: str = "",
    ilanzou_path: str = "/",
    ilanzou_api: str = "https://api.ilanzou.com",
    sync_all_files: bool = False,
):
    master_quark = QuarkClient()
    ok, nick = master_quark.check_login(quark_cookie)
    if not ok:
        raise RuntimeError(f"夸克登录校验失败: {nick}")

    master_source, scan_root_path = _create_source_client(
        ilanzou_user=ilanzou_user,
        ilanzou_pwd=ilanzou_pwd,
        ilanzou_token=ilanzou_token,
        ilanzou_uuid=ilanzou_uuid,
        ilanzou_path=ilanzou_path,
        ilanzou_api=ilanzou_api,
    )

    chk_mgr = SyncCheckpointManager(CHECKPOINT_FILE)
    chk_mgr.data["nickname"] = nick
    base_synced_books = chk_mgr.data.get("total_synced_books", 0)
    bucket_mgr = QuarkBucketManager(parent_dir=parent_dir, bucket_size=bucket_size, initial_state=chk_mgr.data.get("bucket_state"))
    idx_recorder = IndexRecorder(INDEX_FILE)
    failed_recorder = FailedBooksRecorder(FAILED_FILE)
    synced_paths, synced_titles = idx_recorder.load_synced_records()
    failed_paths = failed_recorder.get_recorded_paths()

    raw_completed_dirs = chk_mgr.data.get("completed_dirs") or []
    active_completed_dirs = set() if full_scan else set(raw_completed_dirs)

    logger.info("==================================================")
    logger.info(f"启动多线程全速云端搬运: 网盘 [{nick}] (并发: {concurrency} 线程)")
    logger.info(f"蓝奏云优享版直连服务: {master_source.api_base} (目录: {scan_root_path})")
    logger.info(
        "【直通全量模式】零敏感词拦截、零书名去重"
        + (" | 已开启全格式文件搬运 (含非标准后缀)" if sync_all_files else " | 搬运标准电子书/压缩包后缀")
    )
    logger.info(f"历史断点已同步台账: 共 {len(synced_paths) or len(synced_titles)} 条 | 失败台账跳过: {len(failed_paths)} 条")
    logger.info(
        f"已归档可跳过末端目录: {len(raw_completed_dirs)} 个"
        + (" (当前开启强制全量巡检模式，将重扫全部目录)" if full_scan else "")
    )
    logger.info(f"实时索引输出: {INDEX_FILE}")
    logger.info(f"本次批次目标: {max_books} 本 | 安全运行上限: {max_seconds // 60} 分钟")
    logger.info("==================================================")

    # 任务队列 (容量 200，提供背压控制防内存溢出)
    task_queue = queue.Queue(maxsize=200)
    stop_event = threading.Event()

    # 线程锁：bucket_lock 保证两级分桶目录安全轮转，stat_lock 保证全局计数与断点原子更新
    bucket_lock = threading.Lock()
    stat_lock = threading.Lock()
    dir_lock = threading.Lock()

    dir_pending_counts = collections.Counter()
    dir_failed_counts = collections.Counter()
    dir_scan_finished = set()
    pending_completed_buffer = []
    scan_had_error = [False]

    def _flush_completed_dirs(force: bool = False):
        batch = None
        with dir_lock:
            if pending_completed_buffer and (force or len(pending_completed_buffer) >= 50):
                batch = list(pending_completed_buffer)
                pending_completed_buffer.clear()
        if batch:
            chk_mgr.mark_dirs_completed(batch)

    def _on_dir_scanned(dir_path: str, book_count: int, has_subdirs: bool, scan_ok: bool):
        if not scan_ok:
            scan_had_error[0] = True
            return
        if stop_event.is_set() or has_subdirs or book_count == 0:
            return
        flush_now = False
        with dir_lock:
            dir_scan_finished.add(dir_path)
            if dir_pending_counts[dir_path] == 0 and dir_failed_counts[dir_path] == 0:
                pending_completed_buffer.append(dir_path)
                flush_now = len(pending_completed_buffer) >= 50
        if flush_now:
            _flush_completed_dirs(force=False)

    success_cnt = 0
    fail_cnt = 0
    consecutive_fails = 0
    start_time = time.time()
    last_path = chk_mgr.data.get("last_success_path", "")
    last_saved_path = [last_path]

    def worker_loop(worker_id: int):
        nonlocal success_cnt, fail_cnt, consecutive_fails
        # 每个 Worker 拥有独立的 HTTP 会话，避免并发连接冲突；直连客户端内部使用线程安全凭据
        w_quark = QuarkClient()

        while not stop_event.is_set():
            try:
                task = task_queue.get(timeout=2.0)
            except queue.Empty:
                continue

            if task is None:
                task_queue.task_done()
                break

            f_name, f_path, title, f_dir, f_id = task

            try:
                # 1. 内存流下载 (并发下载全速进行，网络 I/O 完全重叠)
                content = master_source.download_file(f_path, file_id=f_id)

                # 2. 线程安全获取当前分桶 FID
                with bucket_lock:
                    target_fid = bucket_mgr.get_or_create_bucket_fid(w_quark, quark_cookie)

                # 3. 直传夸克网盘 (秒传 + 完整 OSS 合并分片，并发直连)
                fid = w_quark.upload_data(target_fid, f_name, content, quark_cookie)

                if not fid:
                    raise RuntimeError("未返回有效的夸克文件 FID")

                # 4. 判断格式
                low_name = f_name.lower()
                fmt = "zip" if low_name.endswith(".zip") else ("epub" if low_name.endswith(".epub") else "txt")

                # 5. 实时记录轻量级索引 (包含物理全路径，供精确断点识别与机器人秒发导入)
                idx_recorder.record(title=title, fid=fid, format_type=fmt, path=f_path)
                synced_paths.add(f_path)
                synced_titles.add(title)

                flush_dir = False
                with dir_lock:
                    if dir_pending_counts[f_dir] > 0:
                        dir_pending_counts[f_dir] -= 1
                    if f_dir in dir_scan_finished and dir_pending_counts[f_dir] == 0 and dir_failed_counts[f_dir] == 0:
                        pending_completed_buffer.append(f_dir)
                        flush_dir = len(pending_completed_buffer) >= 50
                if flush_dir:
                    _flush_completed_dirs(force=False)

                # 6. 更新成功统计与断点
                with stat_lock:
                    bucket_mgr.current_count += 1
                    success_cnt += 1
                    consecutive_fails = 0
                    last_saved_path[0] = f_path

                    if success_cnt % 20 == 0 or success_cnt == 1:
                        elapsed = time.time() - start_time
                        speed = (success_cnt / elapsed) if elapsed > 0 else 0
                        total_synced = base_synced_books + success_cnt
                        logger.info(
                            f"[线程{worker_id}] 搬运进度: {success_cnt}/{max_books} 本 "
                            f"(总计: {total_synced} 本 | 速率: {speed:.1f} 本/秒) -> 《{title}》 FID: {fid}"
                        )

                    # 每 10 本刷新保存一次断点到磁盘
                    if success_cnt % 10 == 0:
                        chk_mgr.record_success(title, f_path, bucket_mgr, increment=10)

                    if success_cnt >= max_books:
                        logger.info(f"已达到本次设定的批次处理上限 ({max_books} 本)，通知所有线程退出。")
                        stop_event.set()

                    elapsed_now = time.time() - start_time
                    if elapsed_now >= max_seconds:
                        logger.info(f"已达到单批次安全运行时间上限 ({int(elapsed_now // 60)} 分钟)，主动平稳收工，准备下一轮接力。")
                        stop_event.set()

                # 轻微错峰防拥堵
                if delay > 0:
                    time.sleep(delay + random.uniform(0.01, 0.05))

            except Exception as ex:
                with dir_lock:
                    if dir_pending_counts[f_dir] > 0:
                        dir_pending_counts[f_dir] -= 1
                    dir_failed_counts[f_dir] += 1
                with stat_lock:
                    fail_cnt += 1
                    consecutive_fails += 1
                    logger.error(f"[线程{worker_id}] 搬运异常 《{title}》: {ex}")
                    # 自动登记失败书籍台账，确保持久化留存（含失败目录绝不标为已完成，供后续打捞）
                    failed_recorder.record(title, f_path, str(ex), file_id=f_id)
                    failed_paths.add(f_path)
                    if consecutive_fails >= 25:
                        logger.error(f"连续失败 {consecutive_fails} 本，安全熔断退出等待下一轮接力。")
                        stop_event.set()
                time.sleep(1.0)

            finally:
                task_queue.task_done()

    # 启动工作线程池
    workers = []
    for wid in range(1, concurrency + 1):
        t = threading.Thread(target=worker_loop, args=(wid,), daemon=True)
        t.start()
        workers.append(t)

    # 生产者：基于网盘历史索引台账进行全量毫秒级精准增量去重
    logger.info(f"开始扫描源网盘目录树 ({scan_root_path}) 并投递搬运队列...")
    is_all_files_exhausted = False
    sentinels_sent = False
    skipped_synced_count = 0
    skipped_failed_count = 0
    scanned_total_count = 0
    scan_threads = min(4, max(2, concurrency // 2))

    try:
        for item in master_source.list_files(
            scan_root_path,
            completed_dirs=active_completed_dirs,
            on_dir_scanned=_on_dir_scanned,
            scan_concurrency=scan_threads,
            stop_event=stop_event,
            sync_all_files=sync_all_files,
        ):
            if stop_event.is_set():
                break
            if time.time() - start_time >= max_seconds:
                logger.info(f"已达到单批次安全运行时间上限 ({max_seconds // 60} 分钟)，停止投递新任务。")
                stop_event.set()
                break

            f_name = item["name"]
            f_path = item["full_path"]
            f_dir = item.get("dir_path") or os.path.dirname(f_path)
            f_id = str(item.get("file_id") or "")
            title = clean_book_title(f_name)
            scanned_total_count += 1

            # 【直通搬运模式】取消基于纯书名的全局去重，零敏感词拦截
            # 仅依据物理路径跳过已搬运文件，防止重复上传；不同目录、不同版本的同名文件 100% 全量搬运！
            is_already_synced = False
            if f_path in synced_paths:
                is_already_synced = True
            elif not synced_paths and title in synced_titles:
                # 兼容旧版本仅有书名的历史台账，平滑过渡历史已处理数据
                is_already_synced = True

            if is_already_synced:
                skipped_synced_count += 1
                if skipped_synced_count % 3000 == 0:
                    logger.info(f"断点跳过已搬运文件... (已跳过 {skipped_synced_count} 本已搬运书籍 | 当前目录: {f_dir})")
                continue

            if f_path in failed_paths:
                skipped_failed_count += 1
                if skipped_failed_count == 1 or skipped_failed_count % 500 == 0:
                    logger.info(f"跳过已登记失败台账书籍... (已跳过 {skipped_failed_count} 本待全量完结后统一打捞 | 当前目录: {f_dir})")
                continue

            # 发现网盘未收录的新小说，先计入目录未完成数，再阻塞放入并发搬运队列
            with dir_lock:
                dir_pending_counts[f_dir] += 1
            enqueued = False
            while not stop_event.is_set():
                try:
                    task_queue.put((f_name, f_path, title, f_dir, f_id), timeout=1.0)
                    enqueued = True
                    break
                except queue.Full:
                    continue
            if not enqueued:
                with dir_lock:
                    if dir_pending_counts[f_dir] > 0:
                        dir_pending_counts[f_dir] -= 1
        else:
            if not stop_event.is_set():
                # 全部文件已入队，投递退出哨兵并等待工作线程消费完队列尾部的剩余任务
                for _ in range(concurrency):
                    while not stop_event.is_set():
                        try:
                            task_queue.put(None, timeout=1.0)
                            break
                        except queue.Full:
                            continue
                sentinels_sent = True
                for t in workers:
                    t.join(timeout=300)
                if not stop_event.is_set() and not scan_had_error[0]:
                    is_all_files_exhausted = True

    except Exception as e:
        scan_had_error[0] = True
        logger.error(f"扫描源网盘列表异常: {e}")
    finally:
        # 无论何种原因退出扫描，确保通知所有 Worker 停工
        stop_event.set()
        if not sentinels_sent:
            # 清空队列中积压的未消费任务，防止队列满载导致任何阻塞死锁
            try:
                while not task_queue.empty():
                    try:
                        task_queue.get_nowait()
                        task_queue.task_done()
                    except Exception:
                        break
            except Exception:
                pass

            # 尝试投递非阻塞退出哨兵
            for _ in range(concurrency):
                try:
                    task_queue.put_nowait(None)
                except Exception:
                    pass

    # 等待所有工作线程平稳退出 (带超时保护，绝不无限期挂死)
    logger.info("等待所有并发工作线程平稳收工...")
    for t in workers:
        t.join(timeout=10)
    logger.info("所有工作线程已全部安全退出。")

    # 将本批次确认完结的末端目录落盘保存
    _flush_completed_dirs(force=True)

    # 全部目录搬运完毕后统一自动打捞一次；接力途中仅登记台账跳过，绝不反复重捞旧账
    retry_incomplete = False
    if is_all_files_exhausted:
        pending_auto_retry = failed_recorder.get_pending_retry(max_items=0)
        if pending_auto_retry:
            if time.time() - start_time < max_seconds:
                recovered_cnt, remaining_auto_cnt = auto_retry_failed_books(
                    quark_cookie=quark_cookie,
                    master_source=master_source,
                    bucket_mgr=bucket_mgr,
                    idx_recorder=idx_recorder,
                    failed_recorder=failed_recorder,
                    chk_mgr=chk_mgr,
                    delay=delay,
                    concurrency=min(4, max(1, concurrency)),
                    start_time=start_time,
                    max_seconds=max_seconds,
                    synced_paths=synced_paths,
                    synced_titles=synced_titles
                )
                success_cnt += recovered_cnt
                if remaining_auto_cnt > 0:
                    retry_incomplete = True
            else:
                retry_incomplete = True
                logger.info("全量目录已搬运完毕，但本批次运行时间已达到上限，将自动接力最后一轮完成失败书籍的统一打捞。")
    else:
        total_failed_recorded = len(failed_recorder.load_all())
        if total_failed_recorded > 0:
            logger.info(
                f"本批次仍有未搬运目录，已跳过并安全记录失败台账（累计 {total_failed_recorded} 本），"
                "将在全部目录搬运完毕后统一自动打捞一次。"
            )

    # 保存最终剩余断点与最新分桶状态
    with stat_lock:
        remainder = success_cnt % 10
        if remainder > 0:
            chk_mgr.record_success(chk_mgr.data.get("last_success_title", ""), last_saved_path[0], bucket_mgr, increment=remainder)

    b_state = bucket_mgr.export_state()
    total_synced_now = len(synced_paths) if synced_paths else len(synced_titles)
    chk_mgr.data["bucket_state"] = b_state
    chk_mgr.data["total_synced_books"] = total_synced_now
    chk_mgr.save()
    logger.info(f"==================================================")
    logger.info(f"批次完成！本批成功搬运: {success_cnt} 本，失败: {fail_cnt} 本，累计总数: {total_synced_now} 本")
    logger.info(f"已归档可跳过末端目录累计: {len(chk_mgr.data.get('completed_dirs') or [])} 个")
    logger.info(f"实时索引已安全写入: {INDEX_FILE}")
    logger.info(f"==================================================")

    need_relay = False
    if is_all_files_exhausted and not retry_incomplete:
        final_status = "ALL_FINISHED"
        logger.info("恭喜！蓝奏云中全部小说文件已全部搬运并统一补漏完毕！系统已彻底全部收工。")
    else:
        final_status = "NEED_RELAY"
        need_relay = True
        if is_all_files_exhausted and retry_incomplete:
            logger.info("全部目录已搬运完毕，剩余未打捞完的失败书籍将自动接力下一轮收尾打捞...")
        else:
            logger.info("本批次任务平稳收工，后续仍有未搬运书籍，准备自动接力拉起下一批任务...")

    if os.environ.get("GITHUB_OUTPUT"):
        try:
            with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as go:
                go.write(f"final_status={final_status}\n")
                go.write(f"need_relay={'true' if need_relay else 'false'}\n")
        except Exception as e:
            logger.warning(f"写入 GITHUB_OUTPUT 失败: {e}")

    res = {
        "status": final_status,
        "need_relay": need_relay,
        "nickname": nick,
        "concurrency": concurrency,
        "success_count": success_cnt,
        "fail_count": fail_cnt,
        "failed_books_count": len(failed_recorder.load_all()),
        "total_synced_books": total_synced_now,
        "last_checkpoint": last_saved_path[0] or "无",
        "bucket_display": f"{b_state.get('parent_dir')}/{b_state.get('level1_idx'):02d}/{b_state.get('level2_idx'):03d}"
    }
    idx_recorder.close()
    write_github_step_summary(res)
    return res


def auto_retry_failed_books(
    quark_cookie: str,
    master_source: ILanZouClient = None,
    bucket_mgr: QuarkBucketManager = None,
    idx_recorder: IndexRecorder = None,
    failed_recorder: FailedBooksRecorder = None,
    chk_mgr: SyncCheckpointManager = None,
    delay: float = 0.1,
    concurrency: int = 4,
    start_time: float = None,
    max_seconds: int = 18000,
    synced_paths: set = None,
    synced_titles: set = None
) -> tuple[int, int]:
    """全量搬运完结后统一自动打捞一次：多线程并发重试历史失败书籍，每本最多自动打捞一次"""
    pending = failed_recorder.get_pending_retry(max_items=0)
    if not pending:
        return 0, 0

    total_pending = len(pending)
    logger.info("--------------------------------------------------")
    logger.info(f"触发全量完结统一打捞环节: 共检测到 {total_pending} 本待打捞书籍，开始并发打捞 (线程数: {min(concurrency, total_pending)})...")

    task_q = queue.Queue()
    for item in pending:
        task_q.put(item)

    stop_retry = threading.Event()
    bucket_lock = threading.Lock()
    state_lock = threading.Lock()
    success_paths = set()
    failed_updates = {}
    recovered_cnt = [0]
    processed_cnt = [0]

    def _retry_worker(wid: int):
        w_quark = QuarkClient()

        while not stop_retry.is_set():
            if start_time is not None and (time.time() - start_time >= max_seconds):
                stop_retry.set()
                break
            try:
                item = task_q.get(timeout=0.5)
            except queue.Empty:
                break

            title = item.get("title", "")
            f_path = item.get("path", "")
            f_id = str(item.get("file_id") or "")
            f_name = os.path.basename(f_path) or f"{title}.txt"
            cur_retry = item.get("retry_count", 0) + 1

            try:
                if delay > 0:
                    time.sleep(delay)
                content = master_source.download_file(f_path, file_id=f_id)
                with bucket_lock:
                    target_fid = bucket_mgr.get_or_create_bucket_fid(w_quark, quark_cookie)
                fid = w_quark.upload_data(target_fid, f_name, content, quark_cookie)
                if not fid:
                    raise RuntimeError("未返回有效的夸克 FID")

                low_name = f_name.lower()
                fmt = "zip" if low_name.endswith(".zip") else ("epub" if low_name.endswith(".epub") else "txt")
                idx_recorder.record(title=title, fid=fid, format_type=fmt, path=f_path)

                with state_lock:
                    bucket_mgr.current_count += 1
                    success_paths.add(f_path)
                    if synced_paths is not None:
                        synced_paths.add(f_path)
                    if synced_titles is not None and title:
                        synced_titles.add(title)
                    recovered_cnt[0] += 1
                    processed_cnt[0] += 1
                    logger.info(f"[统一打捞-{wid}] 成功补录 ({recovered_cnt[0]}/{total_pending}): 《{title}》 FID: {fid}")

            except Exception as ex:
                err_str = str(ex)
                low_err = err_str.lower()
                is_dead = (
                    "object not found" in low_err
                    or "404" in err_str
                    or "空内容(0字节)" in err_str
                    or "文件不存在" in err_str
                    or "未找到文件" in err_str
                )
                with state_lock:
                    processed_cnt[0] += 1
                    failed_updates[f_path] = {
                        "retry_count": cur_retry,
                        "auto_retried": True,
                        "reason": err_str,
                        "status": "DEAD_LINK" if is_dead else "PENDING_RETRY",
                        "last_retry_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                    }
                    if is_dead:
                        logger.warning(f"[统一打捞-{wid}] 确认为不可用资源/死链 (已归档不再自动重试): 《{title}》 - {err_str}")
                    else:
                        logger.warning(f"[统一打捞-{wid}] 打捞仍未成功 (已保留待人工补漏 retry_failed 重试): 《{title}》 - {err_str}")
            finally:
                task_q.task_done()

    workers = []
    worker_num = min(max(1, concurrency), total_pending)
    for wid in range(1, worker_num + 1):
        t = threading.Thread(target=_retry_worker, args=(wid,), daemon=True)
        t.start()
        workers.append(t)

    for t in workers:
        t.join()

    if success_paths or failed_updates:
        failed_recorder.update_records(success_paths, failed_updates)
        if recovered_cnt[0] > 0:
            chk_mgr.data["bucket_state"] = bucket_mgr.export_state()
            chk_mgr.data["total_synced_books"] = chk_mgr.data.get("total_synced_books", 0) + recovered_cnt[0]
            chk_mgr.save()

    remaining_unprocessed = max(0, total_pending - processed_cnt[0])
    logger.info(
        f"全量统一打捞环节结束: 成功补录 {recovered_cnt[0]} 本 | "
        f"仍失败/确认死链 {len(failed_updates)} 本 | 未及处理 {remaining_unprocessed} 本"
    )
    logger.info("--------------------------------------------------")
    return recovered_cnt[0], remaining_unprocessed


def execute_retry_failed(
    quark_cookie: str,
    parent_dir: str = "/蓝奏云收录",
    bucket_size: int = 3000,
    delay: float = 0.1,
    concurrency: int = 4,
    ilanzou_user: str = "",
    ilanzou_pwd: str = "",
    ilanzou_token: str = "",
    ilanzou_uuid: str = "",
    ilanzou_path: str = "/",
    ilanzou_api: str = "https://api.ilanzou.com",
):
    """专向补漏模式：针对 data/failed_books.jsonl 中的失败书籍进行二次重新打捞"""
    client = QuarkClient()
    ok, nick = client.check_login(quark_cookie)
    if not ok:
        raise RuntimeError(f"夸克登录校验失败: {nick}")

    master_source, _ = _create_source_client(
        ilanzou_user=ilanzou_user,
        ilanzou_pwd=ilanzou_pwd,
        ilanzou_token=ilanzou_token,
        ilanzou_uuid=ilanzou_uuid,
        ilanzou_path=ilanzou_path,
        ilanzou_api=ilanzou_api,
    )

    failed_recorder = FailedBooksRecorder(FAILED_FILE)
    failed_items = failed_recorder.load_all()
    if not failed_items:
        logger.info("当前没有记录在案的失败书籍，无需补漏。")
        return {"status": "SUCCESS", "message": "无失败书籍"}

    chk_mgr = SyncCheckpointManager(CHECKPOINT_FILE)
    bucket_mgr = QuarkBucketManager(parent_dir=parent_dir, bucket_size=bucket_size, initial_state=chk_mgr.data.get("bucket_state"))
    idx_recorder = IndexRecorder(INDEX_FILE)

    logger.info("==================================================")
    logger.info(f"启动专向补漏模式: 网盘 [{nick}]")
    logger.info(f"待补漏书籍总数: {len(failed_items)} 本")
    logger.info(f"蓝奏云优享版直连服务: {master_source.api_base}")
    logger.info("==================================================")

    recovered_paths = set()
    recovered_cnt = 0
    still_failed_cnt = 0

    bucket_lock = threading.Lock()
    stat_lock = threading.Lock()
    task_queue = queue.Queue()

    for item in failed_items:
        task_queue.put(item)

    stop_event = threading.Event()

    def retry_worker(wid: int):
        nonlocal recovered_cnt, still_failed_cnt
        w_quark = QuarkClient()

        while not stop_event.is_set():
            try:
                item = task_queue.get(timeout=2.0)
            except queue.Empty:
                break

            title = item.get("title", "")
            f_path = item.get("path", "")
            f_id = str(item.get("file_id") or "")
            f_name = os.path.basename(f_path) or f"{title}.txt"

            try:
                content = master_source.download_file(f_path, file_id=f_id)
                with bucket_lock:
                    target_fid = bucket_mgr.get_or_create_bucket_fid(w_quark, quark_cookie)
                fid = w_quark.upload_data(target_fid, f_name, content, quark_cookie)
                if not fid:
                    raise RuntimeError("未返回有效的夸克 FID")

                low_name = f_name.lower()
                fmt = "zip" if low_name.endswith(".zip") else ("epub" if low_name.endswith(".epub") else "txt")
                idx_recorder.record(title=title, fid=fid, format_type=fmt, path=f_path)

                with stat_lock:
                    bucket_mgr.current_count += 1
                    recovered_cnt += 1
                    recovered_paths.add(f_path)
                    logger.info(f"[补漏线程{wid}] 成功补录 ({recovered_cnt}/{len(failed_items)}): 《{title}》 FID: {fid}")

            except Exception as ex:
                with stat_lock:
                    still_failed_cnt += 1
                    logger.warning(f"[补漏线程{wid}] 补录仍失败 《{title}》: {ex}")
            finally:
                task_queue.task_done()
                if delay > 0:
                    time.sleep(delay)

    workers = []
    worker_count = min(concurrency, max(1, len(failed_items)))
    for wid in range(1, worker_count + 1):
        t = threading.Thread(target=retry_worker, args=(wid,), daemon=True)
        t.start()
        workers.append(t)

    for t in workers:
        t.join(timeout=300)

    # 剔除成功补录的书籍并更新断点
    if recovered_paths:
        failed_recorder.remove_paths(recovered_paths)
        chk_mgr.record_success(chk_mgr.data.get("last_success_title", ""), chk_mgr.data.get("last_success_path", ""), bucket_mgr, increment=recovered_cnt)

    logger.info("==================================================")
    logger.info(f"专向补漏执行完毕: 成功补录 {recovered_cnt} 本 | 仍不可用 {still_failed_cnt} 本")
    logger.info(f"剩余失败台账已更新保存至: {FAILED_FILE}")
    logger.info("==================================================")

    idx_recorder.close()
    res = {
        "status": "RETRY_COMPLETED",
        "recovered_count": recovered_cnt,
        "still_failed_count": still_failed_cnt,
        "remaining_failed": len(failed_recorder.load_all())
    }
    return res


def main():
    parser = argparse.ArgumentParser(description="独立多线程全速蓝奏云优享版直连到夸克网盘云端搬运工具")
    parser.add_argument("--cookie", type=str, default="", help="夸克 Cookie")
    parser.add_argument("--ilanzou-user", type=str, default="", help="蓝奏云优享版账号(手机号)")
    parser.add_argument("--ilanzou-pwd", type=str, default="", help="蓝奏云优享版登录密码")
    parser.add_argument("--ilanzou-token", type=str, default="", help="蓝奏云优享版 appToken (可选)")
    parser.add_argument("--ilanzou-uuid", type=str, default="", help="蓝奏云优享版 uuid (可选)")
    parser.add_argument("--ilanzou-path", type=str, default="", help="蓝奏云优享版起始目录 (默认 /)")
    parser.add_argument("--ilanzou-api", type=str, default="", help="蓝奏云优享版 API 域名 (默认 https://api.ilanzou.com)")
    parser.add_argument("--max-books", type=int, default=20000, help="单批次本数上限")
    parser.add_argument("--delay", type=float, default=0.05, help="线程错峰微延时")
    parser.add_argument("--concurrency", type=int, default=5, help="并发下载线程数 (默认 5)")
    parser.add_argument("--max-seconds", type=int, default=18000, help="单批次最大安全运行时长(秒)，默认 18000 秒(5小时)")
    parser.add_argument("--retry-failed", action="store_true", help="专向补漏模式 (对历史失败书籍二次打捞)")
    parser.add_argument("--full-scan", action="store_true", help="强制全量巡检 (忽略已完结目录缓存，重扫全部目录查漏)")
    parser.add_argument("--all-files", action="store_true", help="搬运全部格式文件 (不限制仅电子书/压缩包扩展名)")
    parser.add_argument("--compact-index", action="store_true", help="一键深度整理并重压缩所有历史索引分卷 (合卷瘦身)")
    args = parser.parse_args()

    if args.compact_index:
        idx_recorder = IndexRecorder(INDEX_FILE)
        idx_recorder.compact_shards(force=True)
        sys.exit(0)

    cookie = args.cookie or (os.environ.get("QUARK_COOKIE") or "").strip()
    if not cookie:
        for c_file in ["cookie.txt", "data/quark_cookie.txt", "data/dedicated_quark_cookie.txt"]:
            if os.path.exists(c_file):
                try:
                    with open(c_file, "r", encoding="utf-8") as cf:
                        text = cf.read().strip()
                        if text and text != "env_cookie_test":
                            cookie = text
                            logger.info(f"成功从本地文件读取夸克网盘 Cookie: {c_file}")
                            break
                except Exception:
                    pass
    if not cookie:
        cookie = DEFAULT_QUARK_COOKIE.strip()

    ilanzou_user = (args.ilanzou_user or os.environ.get("ILANZOU_USERNAME") or "").strip()
    ilanzou_pwd = (args.ilanzou_pwd or os.environ.get("ILANZOU_PASSWORD") or "").strip()
    ilanzou_token = (args.ilanzou_token or os.environ.get("ILANZOU_TOKEN") or "").strip()
    ilanzou_uuid = (args.ilanzou_uuid or os.environ.get("ILANZOU_UUID") or "").strip()
    ilanzou_path = (args.ilanzou_path or os.environ.get("ILANZOU_ROOT_PATH") or "/").strip() or "/"
    ilanzou_api = (args.ilanzou_api or os.environ.get("ILANZOU_API_BASE") or "https://api.ilanzou.com").strip()

    env_threads = os.environ.get("CONCURRENCY")
    concurrency = int(env_threads) if (env_threads and env_threads.isdigit()) else args.concurrency
    env_sec = os.environ.get("MAX_SECONDS")
    max_seconds = int(env_sec) if (env_sec and env_sec.isdigit()) else args.max_seconds
    is_retry = args.retry_failed or (os.environ.get("RETRY_FAILED") in ["1", "true", "True"])
    is_full_scan = args.full_scan or (os.environ.get("FULL_SCAN") in ["1", "true", "True"])
    is_all_files = args.all_files or (os.environ.get("SYNC_ALL_FILES") in ["1", "true", "True"])

    if not cookie:
        logger.error("未检测到有效的夸克网盘 Cookie！可通过环境变量 QUARK_COOKIE、本地 cookie.txt 或参数 --cookie 传入。")
        sys.exit(1)

    if not ((ilanzou_user and ilanzou_pwd) or ilanzou_token):
        logger.error("未检测到蓝奏云优享版凭据！请配置环境变量 ILANZOU_USERNAME 与 ILANZOU_PASSWORD。")
        sys.exit(1)

    if is_retry:
        execute_retry_failed(
            quark_cookie=cookie,
            delay=args.delay,
            concurrency=min(4, concurrency),
            ilanzou_user=ilanzou_user,
            ilanzou_pwd=ilanzou_pwd,
            ilanzou_token=ilanzou_token,
            ilanzou_uuid=ilanzou_uuid,
            ilanzou_path=ilanzou_path,
            ilanzou_api=ilanzou_api,
        )
    else:
        execute_sync(
            quark_cookie=cookie,
            max_books=args.max_books,
            delay=args.delay,
            concurrency=concurrency,
            max_seconds=max_seconds,
            full_scan=is_full_scan,
            ilanzou_user=ilanzou_user,
            ilanzou_pwd=ilanzou_pwd,
            ilanzou_token=ilanzou_token,
            ilanzou_uuid=ilanzou_uuid,
            ilanzou_path=ilanzou_path,
            ilanzou_api=ilanzou_api,
            sync_all_files=is_all_files,
        )


if __name__ == "__main__":
    main()
