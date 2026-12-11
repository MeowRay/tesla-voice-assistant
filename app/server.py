"""Mandarin voice WebSocket service (Vosk ASR + streaming OpenAI-compatible AI + configurable local/cloud TTS)."""
import argparse
import asyncio
from datetime import datetime
import functools
from http import HTTPStatus
import io
import json
import logging
import os
from pathlib import Path
import re
import shutil
import tempfile
import threading
import time
import uuid
import wave
from zoneinfo import ZoneInfo

import numpy as np
import requests
try:
    import edge_tts
except ImportError:
    edge_tts = None
try:
    import sherpa_onnx
except ImportError:
    sherpa_onnx = None
from vosk import KaldiRecognizer, Model, SetLogLevel
from websockets.asyncio.server import serve
from websockets.datastructures import Headers
from websockets.exceptions import ConnectionClosed
from websockets.http11 import Response

from ble_tools import BLEVehicleController
from ha_tools import HomeAssistantController
from web_search import WebSearchClient

RATE = 16_000
TTS_OUT_RATE = 24_000
MAX_SECONDS = 30
SHANGHAI = ZoneInfo("Asia/Shanghai")
BASE_DIR = Path(__file__).resolve().parent
WEB_INDEX = BASE_DIR / "web" / "index.html"
EXAMPLE_WAV = BASE_DIR / "assets" / "example-question.wav"

SAMPLE_FILE_MAP = {
    "melo": "melo.wav",
    "matcha-baker": "matcha.wav",
    "matcha-zh-en": "matcha-zh-en.wav",
    "edge": "edge.wav",
    "gpt-realtime": "gpt-realtime.wav",
    "gpt-realtime-2.1": "gpt-realtime-2.1.wav",
}

logging.basicConfig(
    level=os.environ.get("VOICE_LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s %(message)s",
)
LOGGER = logging.getLogger("tesla-voice-service")


class InvalidMessage(Exception):
    pass


def parse_allowed_origins(raw: str | None):
    """Always allow Origin-less CLI clients (None), plus configured web origins."""
    origins: list[str | None] = [None]
    if raw:
        for item in raw.split(","):
            val = item.strip()
            if val == "*":
                return None
            if val and val not in origins:
                origins.append(val)
    return origins


def control(message):
    if not isinstance(message, str):
        raise InvalidMessage("需要文本控制帧")
    event = json.loads(message)
    if not isinstance(event, dict) or not isinstance(event.get("type"), str):
        raise InvalidMessage("控制帧缺少 type")
    return event


async def send(ws, kind, **fields):
    await ws.send(json.dumps({"type": kind, **fields}, ensure_ascii=False))


def recognize_chunk(recognizer, pcm):
    if recognizer.AcceptWaveform(pcm):
        return True, json.loads(recognizer.Result())["text"]
    return False, json.loads(recognizer.PartialResult())["partial"]


def sanitize_for_speech(text: str) -> str:
    """Clean Markdown / extra whitespace so TTS and car display read naturally."""
    cleaned = re.sub(r"```[\s\S]*?```", "", text)
    cleaned = re.sub(r"[`*_#>~]", "", cleaned)
    cleaned = re.sub(r"\[([^\]]+)\]\([^)]+\)", r"\1", cleaned)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    return cleaned


def pcm24k_to_wav(pcm: bytes, rate: int = TTS_OUT_RATE) -> bytes:
    buf = io.BytesIO()
    with wave.open(buf, "wb") as wf:
        wf.setnchannels(1)
        wf.setsampwidth(2)
        wf.setframerate(rate)
        wf.writeframes(pcm)
    return buf.getvalue()


def resample_float_to_pcm24k(samples, src_rate: int) -> bytes:
    arr = np.asarray(samples, dtype=np.float32)
    if arr.size == 0:
        return b""
    if src_rate != TTS_OUT_RATE:
        out_len = max(1, int(round(arr.size * TTS_OUT_RATE / float(src_rate))))
        x_old = np.linspace(0.0, 1.0, num=arr.size, endpoint=False, dtype=np.float64)
        x_new = np.linspace(0.0, 1.0, num=out_len, endpoint=False, dtype=np.float64)
        arr = np.interp(x_new, x_old, arr).astype(np.float32)
    pcm16 = np.clip(arr * 32767.0, -32768.0, 32767.0).astype("<i2")
    return pcm16.tobytes()


def interpret_local(text: str):
    now = datetime.now(SHANGHAI)
    if not text:
        return "no_speech", "没有听到清晰的语音。", None
    if any(word in text for word in ("几月", "几号", "日期", "几日", "星期几", "周几")):
        weekdays = "一二三四五六日"
        return (
            "date",
            f"今天是{now.month}月{now.day}日。",
            {"title": "日期", "value": f"{now.date().isoformat()}（星期{weekdays[now.weekday()]}）"},
        )
    if any(word in text for word in ("几点", "时间")):
        return (
            "time",
            f"现在是北京时间{now.hour}点{now.minute}分。",
            {"title": "北京时间", "value": now.strftime("%H:%M")},
        )
    if any(word in text for word in ("你好", "您好", "哈喽")):
        return "greeting", "你好，我可以告诉你今天的日期和现在的时间，也支持空调和亮度演示指令。", None
    if any(word in text for word in ("帮助", "你能做什么", "支持什么")):
        return (
            "help",
            "你可以问今天几月几号、现在几点，或者说调低屏幕亮度、打开空调。",
            {"title": "支持指令", "value": "日期 / 时间 / 问候 / 空调 / 亮度"},
        )
    if "空调" in text or "温度" in text:
        if any(w in text for w in ("关", "停止")):
            return "hvac", "已模拟关闭空调。", {"title": "空调控制（演示）", "value": "关闭"}
        m = re.search(r"(\d{2})", text)
        if m:
            temp = max(16, min(28, int(m.group(1))))
            return "hvac", f"已模拟将空调温度设为{temp}度。", {"title": "空调温度（演示）", "value": f"{temp} °C"}
        if any(w in text for w in ("调高", "升高", "热")):
            return "hvac", "已模拟调高空调温度。", {"title": "空调控制（演示）", "value": "升温"}
        if any(w in text for w in ("调低", "降低", "冷")):
            return "hvac", "已模拟调低空调温度。", {"title": "空调控制（演示）", "value": "降温"}
        return "hvac", "已模拟打开车内空调。", {"title": "空调控制（演示）", "value": "开启"}
    if "亮度" in text or ("屏幕" in text and any(w in text for w in ("亮", "暗"))):
        if any(w in text for w in ("低", "暗", "降", "小")):
            return "display_brightness", "已模拟调低屏幕亮度。", {"title": "屏幕亮度（演示）", "value": "调低"}
        if any(w in text for w in ("高", "亮", "升", "大")):
            return "display_brightness", "已模拟调高屏幕亮度。", {"title": "屏幕亮度（演示）", "value": "调高"}
        return "display_brightness", "已收到屏幕亮度指令。", {"title": "屏幕亮度（演示）", "value": "查看"}
    return "unsupported", "我目前可以回答日期和时间，以及空调、屏幕亮度演示指令。", None


class LLMClient:
    def __init__(
        self,
        base_url: str,
        api_key: str,
        model: str,
        timeout: float = 12.0,
        max_tokens: int = 160,
        system_prompt: str = "",
        ble: BLEVehicleController | None = None,
        ha: HomeAssistantController | None = None,
        web_search: WebSearchClient | None = None,
    ):
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key
        self.model = model
        self.timeout = timeout
        self.max_tokens = max_tokens
        self.system_prompt = system_prompt.strip()
        self.ble = ble
        self.ha = ha
        self.web_search = web_search
        self.endpoint = (
            self.base_url
            if self.base_url.endswith("/chat/completions")
            else f"{self.base_url}/v1/chat/completions"
        )
        self.session = requests.Session()
        self.session.headers.update({
            "Authorization": f"Bearer {self.api_key}",
            "Content-Type": "application/json",
        })

    def _build_messages(
        self,
        text: str,
        history: list[dict[str, str]],
        vehicle_ctx: dict[str, str] | None = None,
    ) -> list[dict[str, object]]:
        now = datetime.now(SHANGHAI)
        weekdays = "一二三四五六日"
        time_info = f"当前北京时间是{now.year}年{now.month}月{now.day}日 星期{weekdays[now.weekday()]} {now.strftime('%H:%M')}。"
        ctx_parts = []
        if vehicle_ctx:
            if vehicle_ctx.get("city"):
                ctx_parts.append(f"车辆当前定位城市：{vehicle_ctx['city']}")
            if vehicle_ctx.get("vehicle_type"):
                ctx_parts.append(f"车型：{vehicle_ctx['vehicle_type']}")
            if vehicle_ctx.get("parked") in ("true", "false"):
                ctx_parts.append("状态：驻车中" if vehicle_ctx["parked"] == "true" else "状态：行驶中")
        ctx_info = ("；".join(ctx_parts) + "。") if ctx_parts else ""

        if self.system_prompt:
            sys_prompt = f"{self.system_prompt}\n{time_info}{ctx_info}".strip()
        else:
            if self.ble and self.ble.enabled:
                confirm_rule = (
                    "对于敏感操作（打开前备箱、打开后备箱、解锁车门、鸣笛），如果车主尚未二次确认，请先用一句话口头确认，得到明确同意后再传 confirmed=true 调用。"
                    if self.ble.confirm_sensitive
                    else ""
                )
                ctrl_note = (
                    "你已接入实车蓝牙控车与实时车况查询工具（get_vehicle_status、control_climate、control_body、control_charging、control_media）。"
                    "当用户查询电量续航、温度、胎压、门窗锁状态、里程，或控制空调、座椅、方向盘、车窗、前后备箱、锁车解锁、充电、哨兵、闪灯鸣笛、媒体音量切歌时，"
                    "请直接调用工具并根据真实返回结果用简短中文播报，绝不编造数值。"
                    f"{confirm_rule}"
                    "如涉及导航、屏幕亮度等未接入的车机功能，请简短说明暂不支持。"
                )
            else:
                ctrl_note = "如涉及空调、屏幕亮度等车辆控制请求，请明确告知这是测试环境模拟响应。"
            if self.ha and self.ha.enabled:
                ha_note = (
                    f"此外你已接入 Home Assistant 智能家居白名单工具（query_home_device、control_home_device），当前支持设备：{self.ha.device_summary_text()}。"
                    "当用户查询或打开/关闭这些家居设备（如车库门或开关）时，请直接调用对应工具，对门类设备必须明确传 open 或 close，并根据返回的 executed 和 message 如实播报。"
                )
                ctrl_note = (ctrl_note + ha_note) if (self.ble and self.ble.enabled) else (ha_note + ctrl_note)
            if self.web_search and self.web_search.enabled:
                ctrl_note += (
                    "你同时已接入实时联网搜索工具 web_search：当用户询问天气、最新新闻、股价汇率、赛事比分、限行政策、"
                    "最新价格或任何需要联网查询的实时事实时，请调用 web_search 并用简短中文播报结果，不要念出网址；"
                    "普通闲聊、控车和控家居不要调用 web_search。"
                )
            sys_prompt = (
                f"你是特斯拉车载中文语音助手，底层由 {self.model} 模型驱动。"
                f"当用户询问你是什么模型或版本时，请直接、如实告知你是 {self.model} 模型。"
                f"{time_info}{ctx_info}"
                "用户输入来自离线语音识别，可能存在轻微同音字或断句误差，请结合语境自然理解。"
                "请用简短、自然、适合语音播报的中文直接回答，通常控制在1到2句话（不超过80字），"
                "不要使用Markdown符号、列表符号、代码块或表情符号。"
                f"{ctrl_note}"
            )
        return [{"role": "system", "content": sys_prompt}, *history, {"role": "user", "content": text}]

    def _all_tools(self) -> list[dict[str, object]]:
        tools: list[dict[str, object]] = []
        if self.ble and self.ble.enabled:
            tools.extend(self.ble.openai_tools())
        if self.ha and self.ha.enabled:
            tools.extend(self.ha.openai_tools())
        if self.web_search and self.web_search.enabled:
            tools.append(self.web_search.openai_tool())
        return tools

    def _execute_tool(self, name: str, arguments: str, vehicle_ctx: dict[str, str] | None) -> str:
        if name == "web_search" and self.web_search and self.web_search.enabled:
            return self.web_search.execute_tool(arguments, vehicle_ctx)
        if self.ha and self.ha.enabled and self.ha.handles_tool(name):
            return self.ha.execute_tool(name, arguments)
        if self.ble and self.ble.enabled:
            return self.ble.execute_tool(name, arguments, vehicle_ctx)
        return json.dumps({"ok": False, "error": f"工具 {name} 未启用"}, ensure_ascii=False)

    def ask(
        self,
        text: str,
        history: list[dict[str, str]],
        vehicle_ctx: dict[str, str] | None = None,
    ) -> tuple[str, int]:
        messages = self._build_messages(text, history, vehicle_ctx)
        tools = self._all_tools() or None
        t0 = time.monotonic()
        for _ in range(3):
            payload: dict[str, object] = {
                "model": self.model,
                "messages": messages,
                "max_tokens": self.max_tokens,
                "temperature": 0.5,
            }
            if tools:
                payload["tools"] = tools
                payload["tool_choice"] = "auto"
            resp = self.session.post(self.endpoint, json=payload, timeout=self.timeout)
            resp.raise_for_status()
            data = resp.json()
            choices = data.get("choices") or []
            if not choices:
                raise RuntimeError("LLM returned empty choices")
            msg = choices[0].get("message") or {}
            tool_calls = msg.get("tool_calls") or []
            if tool_calls and tools:
                messages.append({
                    "role": "assistant",
                    "content": msg.get("content") or "",
                    "tool_calls": tool_calls,
                })
                for tc in tool_calls:
                    fn = tc.get("function") or {}
                    result_str = self._execute_tool(
                        str(fn.get("name") or ""),
                        str(fn.get("arguments") or "{}"),
                        vehicle_ctx,
                    )
                    messages.append({
                        "role": "tool",
                        "tool_call_id": str(tc.get("id") or ""),
                        "content": result_str,
                    })
                continue
            content = msg.get("content") or ""
            reply = sanitize_for_speech(content)
            if not reply:
                raise RuntimeError("LLM returned empty content")
            elapsed_ms = int((time.monotonic() - t0) * 1000)
            return reply, elapsed_ms
        raise RuntimeError("LLM exceeded tool call rounds")

    def stream_tokens(
        self,
        text: str,
        history: list[dict[str, str]],
        vehicle_ctx: dict[str, str] | None = None,
    ):
        """Yield incremental text deltas using OpenAI SSE streaming, with tool calling support."""
        messages = self._build_messages(text, history, vehicle_ctx)
        tools = self._all_tools() or None

        for _ in range(3):
            payload: dict[str, object] = {
                "model": self.model,
                "messages": messages,
                "max_tokens": self.max_tokens,
                "temperature": 0.5,
                "stream": True,
            }
            if tools:
                payload["tools"] = tools
                payload["tool_choice"] = "auto"

            assembled_calls: dict[int, dict[str, object]] = {}
            emitted_text: list[str] = []
            with self.session.post(
                self.endpoint,
                json=payload,
                stream=True,
                timeout=(5.0, self.timeout),
            ) as resp:
                resp.raise_for_status()
                for raw_line in resp.iter_lines(chunk_size=1, decode_unicode=False):
                    if not raw_line:
                        continue
                    line = raw_line.decode("utf-8", errors="ignore").strip()
                    if not line.startswith("data:"):
                        continue
                    data_str = line[5:].strip()
                    if data_str == "[DONE]":
                        break
                    try:
                        chunk = json.loads(data_str)
                    except json.JSONDecodeError:
                        continue
                    choices = chunk.get("choices") or []
                    if not choices:
                        continue
                    delta = choices[0].get("delta") or {}
                    piece = delta.get("content")
                    if piece:
                        emitted_text.append(piece)
                        yield piece
                    for tc in delta.get("tool_calls") or []:
                        idx = int(tc.get("index", 0))
                        entry = assembled_calls.setdefault(
                            idx,
                            {"id": "", "type": "function", "function": {"name": "", "arguments": ""}},
                        )
                        if tc.get("id"):
                            entry["id"] = str(tc["id"])
                        fn = tc.get("function") or {}
                        if fn.get("name"):
                            entry["function"]["name"] += str(fn["name"])
                        if fn.get("arguments"):
                            entry["function"]["arguments"] += str(fn["arguments"])

            if assembled_calls and tools:
                ordered_calls = [assembled_calls[k] for k in sorted(assembled_calls.keys())]
                messages.append({
                    "role": "assistant",
                    "content": "".join(emitted_text),
                    "tool_calls": ordered_calls,
                })
                for tc in ordered_calls:
                    fn = tc["function"]
                    result_str = self._execute_tool(
                        str(fn["name"]),
                        str(fn["arguments"]),
                        vehicle_ctx,
                    )
                    messages.append({
                        "role": "tool",
                        "tool_call_id": str(tc["id"]),
                        "content": result_str,
                    })
                continue
            return


STRONG_BREAKS = set("。！？!?；;…\n")
WEAK_BREAKS = set("，,、：:")


def pop_speech_clauses(buf: str, clause_index: int) -> tuple[list[str], str]:
    """Split accumulated streaming LLM text into natural clauses for low-latency TTS."""
    clauses: list[str] = []
    min_weak = 8 if clause_index == 0 else 14
    cur = []
    idx = 0
    while idx < len(buf):
        ch = buf[idx]
        cur.append(ch)
        s = "".join(cur)
        clean_len = len(re.sub(r"[\s`*_#>~]", "", s))
        if ch in STRONG_BREAKS and clean_len >= 2:
            cleaned = sanitize_for_speech(s)
            if cleaned:
                clauses.append(cleaned)
                clause_index += 1
                min_weak = 14
            cur = []
        elif ch in WEAK_BREAKS and clean_len >= min_weak:
            cleaned = sanitize_for_speech(s)
            if cleaned:
                clauses.append(cleaned)
                clause_index += 1
                min_weak = 14
            cur = []
        idx += 1
    return clauses, "".join(cur)


def synth_command():
    local = shutil.which("espeak-ng")
    if local:
        return [local], None
    espeak_cache = Path.home() / ".cache/tesla-voice-session-espeak/usr"
    lib = espeak_cache / "lib/x86_64-linux-gnu"
    exe = espeak_cache / "bin/espeak-ng"
    if not exe.is_file():
        return None, None
    env = dict(os.environ)
    env["LD_LIBRARY_PATH"] = str(lib) + (":" + env["LD_LIBRARY_PATH"] if env.get("LD_LIBRARY_PATH") else "")
    return [str(exe), f"--path={lib}"], env


class TTSManager:
    """Configurable TTS engine manager supporting melo, matcha-baker, matcha-zh-en, edge, and espeak."""

    def __init__(
        self,
        engine: str,
        models_dir: Path,
        speed: float,
        threads: int,
        edge_voice: str,
        edge_rate: str,
        espeak_cmd: list[str] | None,
        espeak_env: dict[str, str] | None,
    ):
        normalized = engine.strip().lower()
        if normalized == "matcha":
            normalized = "matcha-baker"
        self.requested_engine = normalized
        self.active_engine = normalized
        self.models_dir = models_dir
        self.speed = speed
        self.threads = max(1, threads)
        self.edge_voice = edge_voice
        self.edge_rate = edge_rate
        self.espeak_cmd = espeak_cmd
        self.espeak_env = espeak_env
        self._sherpa_tts = None
        self._sherpa_lock = threading.Lock()
        self._load_local_if_needed()

    def _build_sherpa_config(self, engine: str):
        if sherpa_onnx is None:
            raise RuntimeError("sherpa-onnx 未安装")
        if engine == "melo":
            d = self.models_dir / "vits-melo-tts-zh_en"
            return sherpa_onnx.OfflineTtsConfig(
                model=sherpa_onnx.OfflineTtsModelConfig(
                    vits=sherpa_onnx.OfflineTtsVitsModelConfig(
                        model=str(d / "model.onnx"),
                        lexicon=str(d / "lexicon.txt"),
                        tokens=str(d / "tokens.txt"),
                        dict_dir=str(d / "dict"),
                    ),
                    num_threads=self.threads,
                    provider="cpu",
                ),
                rule_fsts=f"{d / 'phone.fst'},{d / 'date.fst'},{d / 'number.fst'}",
            )
        if engine == "matcha-baker":
            d = self.models_dir / "matcha-icefall-zh-baker"
            return sherpa_onnx.OfflineTtsConfig(
                model=sherpa_onnx.OfflineTtsModelConfig(
                    matcha=sherpa_onnx.OfflineTtsMatchaModelConfig(
                        acoustic_model=str(d / "model-steps-3.onnx"),
                        vocoder=str(d / "vocos-22khz-univ.onnx"),
                        lexicon=str(d / "lexicon.txt"),
                        tokens=str(d / "tokens.txt"),
                        dict_dir=str(d / "dict"),
                    ),
                    num_threads=self.threads,
                    provider="cpu",
                ),
                rule_fsts=f"{d / 'phone.fst'},{d / 'date.fst'},{d / 'number.fst'}",
            )
        if engine == "matcha-zh-en":
            d = self.models_dir / "matcha-icefall-zh-en"
            return sherpa_onnx.OfflineTtsConfig(
                model=sherpa_onnx.OfflineTtsModelConfig(
                    matcha=sherpa_onnx.OfflineTtsMatchaModelConfig(
                        acoustic_model=str(d / "model-steps-3.onnx"),
                        vocoder=str(d / "vocos-16khz-univ.onnx"),
                        lexicon=str(d / "lexicon.txt"),
                        tokens=str(d / "tokens.txt"),
                        data_dir=str(d / "espeak-ng-data"),
                    ),
                    num_threads=self.threads,
                    provider="cpu",
                ),
                rule_fsts=f"{d / 'phone-zh.fst'},{d / 'date-zh.fst'},{d / 'number-zh.fst'}",
            )
        raise ValueError(f"unsupported local TTS engine: {engine}")

    def _load_local_if_needed(self):
        if self.requested_engine not in ("melo", "matcha-baker", "matcha-zh-en"):
            if self.requested_engine == "edge" and edge_tts is None:
                LOGGER.warning("edge-tts unavailable, falling back to espeak")
                self.active_engine = "espeak"
            return
        t0 = time.monotonic()
        try:
            cfg = self._build_sherpa_config(self.requested_engine)
            tts = sherpa_onnx.OfflineTts(cfg)
            # Warm up ONNX graph once at startup so first user turn has zero cold-start penalty.
            _ = tts.generate("你好。", sid=0, speed=self.speed)
            self._sherpa_tts = tts
            self.active_engine = self.requested_engine
            LOGGER.info(
                "Local TTS loaded: engine=%s threads=%d speed=%.2f load=%dms",
                self.active_engine,
                self.threads,
                self.speed,
                int((time.monotonic() - t0) * 1000),
            )
        except Exception as exc:
            LOGGER.warning("Failed to load local TTS %s (%s), fallback to edge/espeak", self.requested_engine, exc)
            self._sherpa_tts = None
            self.active_engine = "edge" if edge_tts is not None else "espeak"

    def health_info(self) -> dict[str, object]:
        voice = self.edge_voice if self.active_engine == "edge" else self.active_engine
        return {
            "engine": self.active_engine,
            "requested": self.requested_engine,
            "voice": voice,
            "speed": self.speed,
            "supported": ["melo", "matcha-baker", "matcha-zh-en", "edge", "espeak"],
        }

    def _run_sherpa_pcm24k(self, text: str) -> bytes:
        with self._sherpa_lock:
            audio = self._sherpa_tts.generate(text, sid=0, speed=self.speed)
        if not audio.samples or audio.sample_rate <= 0:
            raise RuntimeError("sherpa-onnx returned empty audio")
        return resample_float_to_pcm24k(audio.samples, audio.sample_rate)

    async def _run_edge_pcm24k(self, text: str) -> bytes:
        if edge_tts is None:
            raise RuntimeError("edge-tts 未安装")
        comm = edge_tts.Communicate(text, voice=self.edge_voice, rate=self.edge_rate)
        mp3 = bytearray()
        async with asyncio.timeout(10):
            async for chunk in comm.stream():
                if chunk.get("type") == "audio":
                    mp3.extend(chunk["data"])
        if not mp3:
            raise RuntimeError("edge-tts 返回空音频")
        proc = await asyncio.create_subprocess_exec(
            "ffmpeg", "-hide_banner", "-loglevel", "error",
            "-f", "mp3", "-i", "pipe:0",
            "-f", "s16le", "-ac", "1", "-ar", str(TTS_OUT_RATE), "pipe:1",
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            pcm, err = await asyncio.wait_for(proc.communicate(bytes(mp3)), 10)
        finally:
            if proc.returncode is None:
                proc.kill()
                await proc.wait()
        if proc.returncode or not pcm:
            raise RuntimeError(f"ffmpeg mp3->pcm failed: {err.decode('utf-8', 'ignore').strip()}")
        return pcm

    async def _run_espeak_pcm24k(self, text: str) -> bytes:
        if not self.espeak_cmd:
            raise RuntimeError("espeak-ng 未安装")
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "reply.wav"
            proc = await asyncio.create_subprocess_exec(
                *self.espeak_cmd, "-v", "cmn", "-s", "145", "-w", str(path), text,
                env=self.espeak_env,
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL,
            )
            try:
                await asyncio.wait_for(proc.wait(), 10)
            finally:
                if proc.returncode is None:
                    proc.kill()
                    await proc.wait()
            if proc.returncode or not path.is_file():
                raise RuntimeError("espeak-ng 合成失败")
            wav_bytes = path.read_bytes()
        proc2 = await asyncio.create_subprocess_exec(
            "ffmpeg", "-hide_banner", "-loglevel", "error",
            "-f", "wav", "-i", "pipe:0",
            "-f", "s16le", "-ac", "1", "-ar", str(TTS_OUT_RATE), "pipe:1",
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        pcm, _ = await asyncio.wait_for(proc2.communicate(wav_bytes), 10)
        return pcm

    async def synthesize_pcm24k(self, text: str) -> tuple[bytes, int, str]:
        cleaned = sanitize_for_speech(text)
        if not cleaned:
            return b"", 0, self.active_engine
        t0 = time.monotonic()
        if self._sherpa_tts is not None:
            try:
                pcm = await asyncio.to_thread(self._run_sherpa_pcm24k, cleaned)
                return pcm, int((time.monotonic() - t0) * 1000), self.active_engine
            except Exception as exc:
                LOGGER.warning("local TTS %s failed (%s), fallback to edge/espeak", self.active_engine, exc)
        if self.active_engine == "edge" or (self._sherpa_tts is None and edge_tts is not None and self.active_engine != "espeak"):
            try:
                pcm = await self._run_edge_pcm24k(cleaned)
                return pcm, int((time.monotonic() - t0) * 1000), "edge"
            except Exception as exc:
                LOGGER.warning("edge-tts failed (%s), fallback to espeak", exc)
        pcm = await self._run_espeak_pcm24k(cleaned)
        return pcm, int((time.monotonic() - t0) * 1000), "espeak"

    async def synthesize_wav(self, text: str) -> bytes:
        pcm, ms, used = await self.synthesize_pcm24k(text)
        LOGGER.info("tts ok engine=%s latency=%dms pcm=%dB text=%r", used, ms, len(pcm), text[:40])
        return pcm24k_to_wav(pcm, TTS_OUT_RATE)


async def resolve_reply(
    text: str,
    state: "ServiceState",
    history: list[dict[str, str]],
    vehicle_ctx: dict[str, str] | None = None,
):
    if not text:
        return "no_speech", "没有听到清晰的语音。", None

    local_intent, local_reply, local_card = interpret_local(text)
    if state.llm is None:
        return local_intent, local_reply, local_card

    try:
        reply, elapsed_ms = await asyncio.to_thread(state.llm.ask, text, list(history), vehicle_ctx)
        history.append({"role": "user", "content": text})
        history.append({"role": "assistant", "content": reply})
        max_msgs = state.llm_history_turns * 2
        if len(history) > max_msgs:
            del history[:-max_msgs]

        if local_card is not None and not (state.ble and state.ble.enabled):
            card = {"title": f"{local_card['title']} · {state.llm.model}", "value": local_card["value"]}
            intent = local_intent
        else:
            card = {"title": f"AI · {state.llm.model}", "value": f"{elapsed_ms} ms"}
            intent = "ai"
        LOGGER.info("llm ok model=%s latency=%dms reply=%r", state.llm.model, elapsed_ms, reply)
        return intent, reply, card
    except Exception as exc:
        LOGGER.warning("llm failed, fallback to local rules: %s", exc)
        return local_intent, local_reply, local_card


class ServiceState:
    def __init__(
        self,
        model: Model,
        model_name: str,
        tts: TTSManager,
        max_sessions: int,
        idle_timeout: int = 600,
        llm: LLMClient | None = None,
        llm_history_turns: int = 6,
        ble: BLEVehicleController | None = None,
        ha: HomeAssistantController | None = None,
        web_search: WebSearchClient | None = None,
    ):
        self.model = model
        self.model_name = model_name
        self.tts = tts
        self.sem = asyncio.Semaphore(max_sessions)
        self.max_sessions = max_sessions
        self.idle_timeout = idle_timeout
        self.llm = llm
        self.llm_history_turns = llm_history_turns
        self.ble = ble
        self.ha = ha
        self.web_search = web_search
        self.active_sessions = 0
        self.html_bytes = WEB_INDEX.read_bytes() if WEB_INDEX.is_file() else b"<h1>Tesla Voice Service</h1>"
        self.example_wav_bytes = EXAMPLE_WAV.read_bytes() if EXAMPLE_WAV.is_file() else b""


def http_response(status: HTTPStatus, content_type: str, body: bytes, extra_headers: dict[str, str] | None = None):
    headers = Headers([
        ("Content-Type", content_type),
        ("Content-Length", str(len(body))),
        ("Cache-Control", "no-store"),
    ])
    if extra_headers:
        for k, v in extra_headers.items():
            headers[k] = v
    return Response(status.value, status.phrase, headers, body)


async def process_request(state: ServiceState, connection, request):
    path = request.path.split("?", 1)[0]
    is_ws = request.headers.get("Upgrade", "").lower() == "websocket"
    if is_ws:
        if path in ("/", "/ws"):
            return None
        return http_response(HTTPStatus.NOT_FOUND, "text/plain; charset=utf-8", b"WebSocket endpoint is /ws\n")

    if path == "/healthz":
        payload = json.dumps(
            {
                "status": "ok",
                "service": "tesla-voice-service",
                "protocol": "ws-pcm16le-16k",
                "model": state.model_name,
                "tts": state.tts.health_info(),
                "llm": {
                    "enabled": state.llm is not None,
                    "model": state.llm.model if state.llm else None,
                    "base_url": state.llm.base_url if state.llm else None,
                },
                "ble": state.ble.health_info() if state.ble else {"enabled": False},
                "ha": state.ha.health_info() if state.ha else {"enabled": False},
                "web_search": state.web_search.health_info() if state.web_search else {"enabled": False},
                "rate": RATE,
                "max_seconds": MAX_SECONDS,
                "active_sessions": state.active_sessions,
                "max_sessions": state.max_sessions,
            },
            ensure_ascii=False,
        ).encode("utf-8")
        return http_response(HTTPStatus.OK, "application/json; charset=utf-8", payload)

    if path in ("/", "/index.html"):
        return http_response(HTTPStatus.OK, "text/html; charset=utf-8", state.html_bytes)

    if path == "/example-question.wav" and state.example_wav_bytes:
        return http_response(HTTPStatus.OK, "audio/wav", state.example_wav_bytes)

    if path == "/tts-samples":
        samples_dir = state.tts.models_dir / "samples"
        items = []
        for name, fname in SAMPLE_FILE_MAP.items():
            f = samples_dir / fname
            if f.is_file() and f.stat().st_size > 44:
                items.append({"engine": name, "url": f"/tts-sample/{name}.wav", "bytes": f.stat().st_size})
        payload = json.dumps({"active": state.tts.active_engine, "samples": items}, ensure_ascii=False).encode("utf-8")
        return http_response(HTTPStatus.OK, "application/json; charset=utf-8", payload)

    if path.startswith("/tts-sample/") and path.endswith(".wav"):
        name = path[len("/tts-sample/"):-len(".wav")]
        fname = SAMPLE_FILE_MAP.get(name)
        if fname:
            sample_path = state.tts.models_dir / "samples" / fname
            if sample_path.is_file() and sample_path.stat().st_size > 44:
                return http_response(HTTPStatus.OK, "audio/wav", sample_path.read_bytes())
        return http_response(HTTPStatus.NOT_FOUND, "text/plain; charset=utf-8", b"Sample not found\n")

    return http_response(HTTPStatus.NOT_FOUND, "text/plain; charset=utf-8", b"Not Found\n")


async def stream_llm_and_tts(
    ws,
    turn: str,
    transcript: str,
    state: ServiceState,
    history: list[dict[str, str]],
    vehicle_ctx: dict[str, str] | None,
):
    """Stream LLM tokens -> split into clauses -> synthesize PCM24k per clause -> push over WS immediately."""
    t_start = time.monotonic()
    if not transcript:
        await send(ws, "result", turn=turn, heard="", intent="no_speech", reply="", card=None)
        await send(ws, "done", turn=turn)
        return

    local_intent, local_reply, local_card = interpret_local(transcript)
    if state.llm is None:
        pcm, tts_ms, used = await state.tts.synthesize_pcm24k(local_reply)
        if pcm:
            await send(ws, "audio_chunk", turn=turn, seq=1, rate=TTS_OUT_RATE, channels=1, format="pcm_s16le", bytes=len(pcm), text=local_reply)
            await ws.send(pcm)
        await send(ws, "result", turn=turn, heard=transcript, intent=local_intent, reply=local_reply, card=local_card)
        await send(ws, "done", turn=turn)
        LOGGER.info("stream turn=%s local engine=%s tts=%dms", turn[:8], used, tts_ms)
        return

    loop = asyncio.get_running_loop()
    clause_q: asyncio.Queue[str | None] = asyncio.Queue()
    full_chunks: list[str] = []
    llm_err: list[Exception] = []
    ttft_ms = 0
    llm_done_ms = 0

    def producer():
        nonlocal ttft_ms, llm_done_ms
        buf = ""
        clause_idx = 0
        try:
            for piece in state.llm.stream_tokens(transcript, list(history), vehicle_ctx):
                if ttft_ms == 0:
                    ttft_ms = int((time.monotonic() - t_start) * 1000)
                full_chunks.append(piece)
                buf += piece
                ready_clauses, buf = pop_speech_clauses(buf, clause_idx)
                for cl in ready_clauses:
                    clause_idx += 1
                    loop.call_soon_threadsafe(clause_q.put_nowait, cl)
            rem = sanitize_for_speech(buf)
            if rem:
                loop.call_soon_threadsafe(clause_q.put_nowait, rem)
        except Exception as exc:
            llm_err.append(exc)
        finally:
            llm_done_ms = int((time.monotonic() - t_start) * 1000)
            loop.call_soon_threadsafe(clause_q.put_nowait, None)

    prod_task = asyncio.create_task(asyncio.to_thread(producer))

    seq = 0
    first_audio_ms = 0
    total_tts_ms = 0
    total_pcm_bytes = 0
    used_engine = state.tts.active_engine

    while True:
        clause = await clause_q.get()
        if clause is None:
            break
        pcm, tts_ms, used_engine = await state.tts.synthesize_pcm24k(clause)
        total_tts_ms += tts_ms
        if pcm:
            seq += 1
            total_pcm_bytes += len(pcm)
            if first_audio_ms == 0:
                first_audio_ms = int((time.monotonic() - t_start) * 1000)
            await send(
                ws,
                "audio_chunk",
                turn=turn,
                seq=seq,
                rate=TTS_OUT_RATE,
                channels=1,
                format="pcm_s16le",
                bytes=len(pcm),
                text=clause,
            )
            await ws.send(pcm)

    await prod_task

    full_reply = sanitize_for_speech("".join(full_chunks))
    if llm_err and not full_reply:
        LOGGER.warning("stream llm failed (%s), fallback to local rules", llm_err[0])
        full_reply = local_reply
        intent = local_intent
        card = local_card
        pcm, tts_ms, used_engine = await state.tts.synthesize_pcm24k(full_reply)
        total_tts_ms += tts_ms
        if pcm:
            seq += 1
            total_pcm_bytes += len(pcm)
            if first_audio_ms == 0:
                first_audio_ms = int((time.monotonic() - t_start) * 1000)
            await send(
                ws,
                "audio_chunk",
                turn=turn,
                seq=seq,
                rate=TTS_OUT_RATE,
                channels=1,
                format="pcm_s16le",
                bytes=len(pcm),
                text=full_reply,
            )
            await ws.send(pcm)
    else:
        history.append({"role": "user", "content": transcript})
        history.append({"role": "assistant", "content": full_reply})
        max_msgs = state.llm_history_turns * 2
        if len(history) > max_msgs:
            del history[:-max_msgs]
        if local_card is not None and not (state.ble and state.ble.enabled):
            card = {"title": f"{local_card['title']} · {state.llm.model}", "value": local_card["value"]}
            intent = local_intent
        else:
            card = {"title": f"AI · {state.llm.model}", "value": f"{llm_done_ms} ms"}
            intent = "ai"

    total_ms = int((time.monotonic() - t_start) * 1000)
    LOGGER.info(
        "stream turn=%s model=%s tts=%s ttft=%dms first_audio=%dms llm_total=%dms tts_total=%dms total=%dms chunks=%d pcm=%dB heard=%r reply=%r",
        turn[:8],
        state.llm.model,
        used_engine,
        ttft_ms,
        first_audio_ms,
        llm_done_ms,
        total_tts_ms,
        total_ms,
        seq,
        total_pcm_bytes,
        transcript,
        full_reply,
    )
    await send(ws, "result", turn=turn, heard=transcript, intent=intent, reply=full_reply, card=card)
    await send(ws, "done", turn=turn)


async def session(ws, state: ServiceState, history: list[dict[str, str]]):
    start = control(await asyncio.wait_for(ws.recv(), state.idle_timeout))
    if (
        start.get("type") != "listen"
        or start.get("format") != "pcm_s16le"
        or start.get("rate") != RATE
        or start.get("channels") != 1
    ):
        raise InvalidMessage("需要 listen 和 16 kHz 单声道 PCM16LE")
    stream_audio = bool(start.get("stream_audio", False))
    raw_ctx = start.get("context")
    vehicle_ctx = {str(k): str(v) for k, v in raw_ctx.items() if v is not None} if isinstance(raw_ctx, dict) else None

    turn = uuid.uuid4().hex
    recognizer = await asyncio.to_thread(KaldiRecognizer, state.model, RATE)
    await send(ws, "ready", turn=turn)
    segments: list[str] = []
    size = 0
    previous = ""
    async with asyncio.timeout(45):
        while True:
            packet = await asyncio.wait_for(ws.recv(), 15)
            if isinstance(packet, bytes):
                if not packet or len(packet) % 2:
                    raise InvalidMessage("音频必须含完整的 PCM16 采样")
                size += len(packet)
                if size > MAX_SECONDS * RATE * 2:
                    raise InvalidMessage("单轮音频超过 30 秒")
                closed, words = await asyncio.to_thread(recognize_chunk, recognizer, packet)
                if closed:
                    segments.append(words)
                stable = "".join(segments)
                draft = stable if closed else stable + words
                draft = "".join(draft.split())
                if draft and draft != previous:
                    await send(ws, "draft", turn=turn, text=draft)
                    previous = draft
                continue
            event = control(packet)
            if event == {"type": "cancel", "turn": turn}:
                await send(ws, "cancelled", turn=turn)
                LOGGER.info("turn=%s cancelled bytes=%d", turn[:8], size)
                return
            if event != {"type": "end", "turn": turn}:
                raise InvalidMessage("本轮只接受音频、end 或 cancel")
            break

    final = json.loads(await asyncio.to_thread(recognizer.FinalResult))["text"]
    transcript = "".join("".join([*segments, final]).split())

    if stream_audio:
        await stream_llm_and_tts(ws, turn, transcript, state, history, vehicle_ctx)
        return

    intent, reply, card = await resolve_reply(transcript, state, history, vehicle_ctx)
    LOGGER.info("turn=%s bytes=%d intent=%s heard=%r reply=%r", turn[:8], size, intent, transcript, reply)
    await send(ws, "result", turn=turn, heard=transcript, intent=intent, reply=reply, card=card)
    receipt = control(await asyncio.wait_for(ws.recv(), 15))
    if receipt == {"type": "cancel", "turn": turn}:
        await send(ws, "cancelled", turn=turn)
        return
    if receipt != {"type": "rendered", "turn": turn}:
        raise InvalidMessage("本轮须确认已显示结果")
    wav = await state.tts.synthesize_wav(reply)
    await send(ws, "speech", turn=turn, format="wav", bytes=len(wav))
    await ws.send(wav)
    await send(ws, "done", turn=turn)


async def connection(ws, state: ServiceState):
    if state.sem.locked():
        await ws.close(code=1013, reason="服务繁忙，请稍后重试")
        return
    async with state.sem:
        state.active_sessions += 1
        peer = ws.remote_address
        history: list[dict[str, str]] = []
        LOGGER.info("ws connected peer=%s path=%s active=%d", peer, ws.request.path, state.active_sessions)
        try:
            while True:
                await session(ws, state, history)
        except ConnectionClosed:
            return
        except (InvalidMessage, ValueError, TimeoutError) as exc:
            LOGGER.warning("ws closed peer=%s err=%s", peer, exc)
            await ws.close(code=1008, reason=str(exc)[:32] or "会话超时")
        except Exception:
            LOGGER.exception("语音处理失败")
            await ws.close(code=1011, reason="语音处理失败")
        finally:
            state.active_sessions -= 1
            LOGGER.info("ws disconnected peer=%s active=%d", peer, state.active_sessions)


async def main(args):
    if not (args.model / "am/final.mdl").is_file():
        raise SystemExit(f"请用 --model 指定已解压的 Vosk 中文模型目录：{args.model}")
    SetLogLevel(-1)
    espeak_cmd, espeak_env = synth_command()
    LOGGER.info("Loading Vosk model from %s ...", args.model)
    model = Model(str(args.model))

    tts = TTSManager(
        engine=args.tts_engine,
        models_dir=args.tts_models_dir,
        speed=args.tts_speed,
        threads=args.tts_threads,
        edge_voice=args.tts_voice,
        edge_rate=args.tts_rate,
        espeak_cmd=espeak_cmd,
        espeak_env=espeak_env,
    )

    ble = BLEVehicleController(
        enabled=args.ble_control_enabled,
        proxy_url=args.ble_proxy_url,
        default_vin=args.ble_proxy_vin,
        confirm_sensitive=args.ble_confirm_sensitive,
        timeout=args.ble_timeout,
    )
    LOGGER.info("BLE control: %s", ble.health_info())

    ha = HomeAssistantController(
        enabled=args.ha_control_enabled,
        devices_file=args.ha_devices_file,
        timeout=args.ha_timeout,
    )
    LOGGER.info("HA control: %s", ha.health_info())

    ws_effort = "" if args.web_search_effort.lower() in ("omit", "off") else args.web_search_effort
    ws_fallback_url = "" if args.web_search_fallback_url.lower() in ("none", "off") else args.web_search_fallback_url
    ws_fallback_effort = "" if args.web_search_fallback_effort.lower() in ("omit", "off") else args.web_search_fallback_effort
    web_search = WebSearchClient(
        enabled=args.web_search_enabled,
        base_url=args.web_search_base_url or args.llm_base_url or "https://api.openai.com",
        api_key=args.web_search_api_key or args.llm_api_key or os.environ.get("REALTIME_API_KEY", ""),
        model=args.web_search_model,
        effort=ws_effort,
        context_size=args.web_search_context_size,
        timeout=args.web_search_timeout,
        fallback_url=ws_fallback_url,
        fallback_api_key=args.web_search_fallback_api_key or os.environ.get("REALTIME_API_KEY", ""),
        fallback_model=args.web_search_fallback_model,
        fallback_effort=ws_fallback_effort,
    )
    LOGGER.info("Web search: %s", web_search.health_info())

    llm = None
    if args.llm_base_url and args.llm_api_key and args.llm_model:
        llm = LLMClient(
            base_url=args.llm_base_url,
            api_key=args.llm_api_key,
            model=args.llm_model,
            timeout=args.llm_timeout,
            max_tokens=args.llm_max_tokens,
            system_prompt=args.llm_system_prompt,
            ble=ble,
            ha=ha,
            web_search=web_search,
        )
        LOGGER.info("LLM enabled: model=%s endpoint=%s", llm.model, llm.endpoint)
    else:
        LOGGER.info("LLM disabled; using local rule intent engine")

    state = ServiceState(
        model=model,
        model_name=args.model.name,
        tts=tts,
        max_sessions=args.max_sessions,
        idle_timeout=args.idle_timeout,
        llm=llm,
        llm_history_turns=args.llm_history_turns,
        ble=ble,
        ha=ha,
        web_search=web_search,
    )
    LOGGER.info("TTS active: %s", tts.health_info())
    origins = parse_allowed_origins(args.allowed_origins)
    LOGGER.info("Allowed WebSocket origins: %s", origins)
    handler = functools.partial(connection, state=state)
    http_handler = functools.partial(process_request, state)
    async with serve(
        handler,
        args.host,
        args.port,
        origins=origins,
        process_request=http_handler,
        server_header=None,
        max_size=2 * 1024 * 1024,
        compression=None,
    ) as listener:
        sock_addr = listener.sockets[0].getsockname()
        LOGGER.info("Listening on http://%s:%s (WS /ws and /)", sock_addr[0], sock_addr[1])
        await asyncio.Future()


if __name__ == "__main__":
    default_model = Path(
        os.environ.get(
            "VOICE_MODEL_DIR",
            str(Path.home() / ".cache/tesla-voice-session-models/vosk-model-small-cn-0.22"),
        )
    )
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default=os.environ.get("VOICE_HOST", "0.0.0.0"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("VOICE_PORT", "18765")))
    parser.add_argument("--model", type=Path, default=default_model)
    parser.add_argument(
        "--allowed-origins",
        default=os.environ.get("VOICE_ALLOWED_ORIGINS", "https://voice.example.com"),
        help="Comma-separated allowed browser Origin headers, or '*' for any",
    )
    parser.add_argument("--max-sessions", type=int, default=int(os.environ.get("VOICE_MAX_SESSIONS", "16")))
    parser.add_argument("--idle-timeout", type=int, default=int(os.environ.get("VOICE_IDLE_TIMEOUT", "600")))
    parser.add_argument("--llm-base-url", default=os.environ.get("LLM_BASE_URL", ""))
    parser.add_argument("--llm-api-key", default=os.environ.get("LLM_API_KEY", ""))
    parser.add_argument("--llm-model", default=os.environ.get("LLM_MODEL", ""))
    parser.add_argument("--llm-timeout", type=float, default=float(os.environ.get("LLM_TIMEOUT", "12")))
    parser.add_argument("--llm-max-tokens", type=int, default=int(os.environ.get("LLM_MAX_TOKENS", "160")))
    parser.add_argument("--llm-history-turns", type=int, default=int(os.environ.get("LLM_HISTORY_TURNS", "6")))
    parser.add_argument("--llm-system-prompt", default=os.environ.get("LLM_SYSTEM_PROMPT", ""))
    parser.add_argument("--tts-engine", default=os.environ.get("TTS_ENGINE", "melo"))
    parser.add_argument("--tts-models-dir", type=Path, default=Path(os.environ.get("TTS_MODELS_DIR", "/models/tts")))
    parser.add_argument("--tts-speed", type=float, default=float(os.environ.get("TTS_SPEED", "1.05")))
    parser.add_argument("--tts-threads", type=int, default=int(os.environ.get("TTS_THREADS", "8")))
    parser.add_argument("--tts-voice", default=os.environ.get("TTS_VOICE", "zh-CN-XiaoxiaoNeural"))
    parser.add_argument("--tts-rate", default=os.environ.get("TTS_RATE", "+5%"))
    parser.add_argument(
        "--ble-control-enabled",
        default=os.environ.get("BLE_CONTROL_ENABLED", "false").lower() in ("1", "true", "yes", "on"),
        action="store_true",
    )
    parser.add_argument("--ble-proxy-url", default=os.environ.get("BLE_PROXY_URL", ""))
    parser.add_argument("--ble-proxy-vin", default=os.environ.get("BLE_PROXY_VIN", ""))
    parser.add_argument(
        "--ble-confirm-sensitive",
        default=os.environ.get("BLE_CONFIRM_SENSITIVE", "true").lower() in ("1", "true", "yes", "on"),
        action="store_true",
    )
    parser.add_argument("--ble-timeout", type=float, default=float(os.environ.get("BLE_TIMEOUT_SEC", "18")))
    parser.add_argument(
        "--ha-control-enabled",
        default=os.environ.get("HA_CONTROL_ENABLED", "false").lower() in ("1", "true", "yes", "on"),
        action="store_true",
    )
    parser.add_argument("--ha-devices-file", default=os.environ.get("HA_DEVICES_FILE", "/config/ha_devices.json"))
    parser.add_argument("--ha-timeout", type=float, default=float(os.environ.get("HA_TIMEOUT_SEC", "12")))
    parser.add_argument(
        "--web-search-enabled",
        default=os.environ.get("WEB_SEARCH_ENABLED", "false").lower() in ("1", "true", "yes", "on"),
        action="store_true",
    )
    parser.add_argument("--web-search-base-url", default=os.environ.get("WEB_SEARCH_BASE_URL", ""))
    parser.add_argument("--web-search-api-key", default=os.environ.get("WEB_SEARCH_API_KEY", ""))
    parser.add_argument("--web-search-model", default=os.environ.get("WEB_SEARCH_MODEL", "gpt-4.1-mini"))
    parser.add_argument("--web-search-effort", default=os.environ.get("WEB_SEARCH_EFFORT", ""))
    parser.add_argument("--web-search-context-size", default=os.environ.get("WEB_SEARCH_CONTEXT_SIZE", "low"))
    parser.add_argument("--web-search-timeout", type=float, default=float(os.environ.get("WEB_SEARCH_TIMEOUT_SEC", "15")))
    parser.add_argument("--web-search-fallback-url", default=os.environ.get("WEB_SEARCH_FALLBACK_URL", ""))
    parser.add_argument("--web-search-fallback-api-key", default=os.environ.get("WEB_SEARCH_FALLBACK_API_KEY", ""))
    parser.add_argument("--web-search-fallback-model", default=os.environ.get("WEB_SEARCH_FALLBACK_MODEL", "gpt-4.1-mini"))
    parser.add_argument("--web-search-fallback-effort", default=os.environ.get("WEB_SEARCH_FALLBACK_EFFORT", ""))
    try:
        asyncio.run(main(parser.parse_args()))
    except KeyboardInterrupt:
        pass
