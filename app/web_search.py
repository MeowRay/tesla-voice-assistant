"""Configurable Responses API web_search tool (primary + automatic fallback)."""
from __future__ import annotations

from datetime import datetime
import json
import logging
import re
import time
from typing import Any
from zoneinfo import ZoneInfo

import requests

LOGGER = logging.getLogger("tesla-voice-service")
SHANGHAI = ZoneInfo("Asia/Shanghai")

RE_PAREN_MD_LINK = re.compile(r"[（(]\s*\[[^\]]*\]\(https?://[^)]+\)\s*[）)]")
RE_MD_LINK = re.compile(r"\[([^\]]+)\]\(https?://[^)]+\)")
RE_RAW_URL = re.compile(r"https?://\S+")


def clean_search_text_for_voice(text: str) -> str:
    s = RE_PAREN_MD_LINK.sub("", text)

    def _repl(match: re.Match[str]) -> str:
        label = match.group(1).strip()
        if "." in label and " " not in label:
            return ""
        return label

    s = RE_MD_LINK.sub(_repl, s)
    s = RE_RAW_URL.sub("", s)
    for tok in ("**", "__", "`", "###", "##", "#"):
        s = s.replace(tok, "")
    s = re.sub(r"\s+", " ", s).strip()
    if len(s) > 500:
        s = s[:500] + "…"
    return s


def _responses_endpoint(base_url: str) -> str:
    b = base_url.strip().rstrip("/")
    if b.endswith("/responses"):
        return b
    if b.endswith("/v1"):
        return f"{b}/responses"
    return f"{b}/v1/responses"


class WebSearchClient:
    def __init__(
        self,
        enabled: bool,
        base_url: str,
        api_key: str,
        model: str = "gpt-4.1-mini",
        effort: str = "",
        context_size: str = "low",
        timeout: float = 15.0,
        fallback_url: str = "",
        fallback_api_key: str = "",
        fallback_model: str = "gpt-4.1-mini",
        fallback_effort: str = "",
    ):
        self.base_url = base_url.strip().rstrip("/")
        self.api_key = api_key.strip()
        self.model = model.strip()
        self.effort = effort.strip()
        self.context_size = context_size.strip() or "low"
        self.timeout = max(5.0, timeout)
        self.fallback_url = fallback_url.strip().rstrip("/")
        self.fallback_api_key = fallback_api_key.strip()
        self.fallback_model = fallback_model.strip()
        self.fallback_effort = fallback_effort.strip()
        self.enabled = bool(enabled) and (self.has_primary() or self.has_fallback())
        self.session = requests.Session()

    def has_primary(self) -> bool:
        return bool(self.base_url and self.api_key and self.model)

    def has_fallback(self) -> bool:
        return bool(self.fallback_url and self.fallback_api_key and self.fallback_model)

    def health_info(self) -> dict[str, Any]:
        return {
            "enabled": self.enabled,
            "base_url": self.base_url if (self.enabled and self.has_primary()) else None,
            "model": self.model if (self.enabled and self.has_primary()) else None,
            "effort": self.effort if (self.enabled and self.has_primary()) else None,
            "fallback_enabled": self.enabled and self.has_fallback(),
            "fallback_model": self.fallback_model if (self.enabled and self.has_fallback()) else None,
        }

    def openai_tool(self) -> dict[str, Any]:
        return {
            "type": "function",
            "function": {
                "name": "web_search",
                "description": (
                    "联网搜索互联网实时信息，用于查询天气、最新新闻、股价汇率、赛事比分、限行政策、"
                    "商品价格、门店营业时间或任何不确定的最新事实。普通闲聊、已知常识和控车操作不要调用。"
                ),
                "parameters": {
                    "type": "object",
                    "properties": {
                        "query": {
                            "type": "string",
                            "description": "简洁明确的中文或英文搜索问题或关键词。",
                        }
                    },
                    "required": ["query"],
                },
            },
        }

    def _call_responses(
        self,
        base_url: str,
        api_key: str,
        model: str,
        effort: str,
        query: str,
        city: str,
    ) -> tuple[str, bool]:
        now = datetime.now(SHANGHAI)
        weekdays = "一二三四五六日"
        header = f"当前北京时间：{now.year}年{now.month}月{now.day}日 星期{weekdays[now.weekday()]} {now.strftime('%H:%M')}"
        if city:
            header += f"；车辆当前定位城市：{city}"
        prompt = (
            f"{header}。\n"
            f"请联网搜索并直接给出准确、简洁的中文事实摘要（2到4句话，适合语音播报，不要包含网址、域名或Markdown格式）：\n"
            f"{query}"
        )
        payload: dict[str, Any] = {
            "model": model,
            "tools": [{"type": "web_search", "search_context_size": self.context_size}],
            "input": prompt,
        }
        if effort:
            payload["reasoning"] = {"effort": effort}

        resp = self.session.post(
            _responses_endpoint(base_url),
            headers={
                "Authorization": f"Bearer {api_key}",
                "Content-Type": "application/json",
            },
            json=payload,
            timeout=self.timeout,
        )
        data = resp.json()
        if resp.status_code >= 400 or data.get("error"):
            err = data.get("error") or {}
            msg = err.get("message") if isinstance(err, dict) else str(err)
            raise RuntimeError(f"HTTP {resp.status_code}: {msg or resp.text[:160]}")

        used_ws = False
        parts: list[str] = []
        for item in data.get("output") or []:
            if item.get("type") == "web_search_call":
                used_ws = True
            if item.get("type") == "message":
                for c_item in item.get("content") or []:
                    if c_item.get("text"):
                        parts.append(str(c_item["text"]))
        text = "".join(parts).strip() or str(data.get("output_text") or "").strip()
        text = clean_search_text_for_voice(text)
        if not text:
            raise RuntimeError("empty search output")
        return text, used_ws

    def execute_tool(self, raw_args: str, vehicle_ctx: dict[str, str] | None = None) -> str:
        t0 = time.monotonic()
        city = str((vehicle_ctx or {}).get("city") or "").strip()
        try:
            args = json.loads(raw_args) if raw_args and raw_args.strip() else {}
            query = str(args.get("query") or "").strip() if isinstance(args, dict) else ""
            if not query:
                out: dict[str, Any] = {"ok": False, "error": "缺少搜索关键词 query"}
            else:
                out = self._dispatch(query, city)
        except Exception as exc:
            out = {"ok": False, "error": str(exc)}
        text = json.dumps(out, ensure_ascii=False)
        LOGGER.info(
            "web_search city=%r elapsed=%dms args=%s result=%s",
            city,
            int((time.monotonic() - t0) * 1000),
            (raw_args or "")[:160],
            text[:280],
        )
        return text

    def _dispatch(self, query: str, city: str) -> dict[str, Any]:
        if not self.enabled:
            return {"ok": False, "error": "联网搜索功能未启用"}
        primary_err: Exception | None = None
        if self.has_primary():
            try:
                ans, used_ws = self._call_responses(
                    self.base_url, self.api_key, self.model, self.effort, query, city
                )
                return {
                    "ok": True,
                    "provider": "primary",
                    "model": self.model,
                    "used_web_search": used_ws,
                    "answer": ans,
                }
            except Exception as exc:
                primary_err = exc
                LOGGER.warning("web_search primary failed (model=%s): %s", self.model, exc)

        if self.has_fallback():
            try:
                ans, used_ws = self._call_responses(
                    self.fallback_url,
                    self.fallback_api_key,
                    self.fallback_model,
                    self.fallback_effort,
                    query,
                    city,
                )
                return {
                    "ok": True,
                    "provider": "fallback",
                    "model": self.fallback_model,
                    "used_web_search": used_ws,
                    "answer": ans,
                }
            except Exception as exc:
                LOGGER.warning("web_search fallback failed (model=%s): %s", self.fallback_model, exc)
                return {"ok": False, "error": f"联网搜索失败（主源与备用源均不可用）: {exc}"}

        return {"ok": False, "error": f"联网搜索失败: {primary_err}"}
