"""CLI test client for Tesla voice WebSocket service (supports local ws://, remote wss://, custom CA, and host IP override)."""
import argparse
import asyncio
import io
import json
import os
from pathlib import Path
import ssl
import tempfile
from urllib.parse import urlparse
import wave

from websockets.asyncio.client import connect

RATE = 16_000


async def send(ws, event, **fields):
    await ws.send(json.dumps({"type": event, **fields}, ensure_ascii=False))


def save_wave(path: Path, data: bytes):
    with wave.open(io.BytesIO(data), "rb") as wav:
        if wav.getnframes() == 0:
            raise ValueError("收到空的回复音频")
    tmp_path = None
    try:
        with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as tmp:
            tmp_path = Path(tmp.name)
            tmp.write(data)
        os.replace(tmp_path, path)
    finally:
        if tmp_path:
            tmp_path.unlink(missing_ok=True)


async def stream_input(ws, source, turn, cancel_ms, realtime=True):
    frames = 0
    while audio := source.readframes(RATE // 10):
        await ws.send(audio)
        frames += len(audio) // 2
        if cancel_ms is not None and frames * 1000 >= RATE * cancel_ms:
            await send(ws, "cancel", turn=turn)
            return
        if realtime:
            await asyncio.sleep(len(audio) / (2 * RATE))
    await send(ws, "end", turn=turn)


async def talk(ws, source, output, cancel_ms=None, realtime=True):
    if (source.getframerate(), source.getnchannels(), source.getsampwidth(), source.getcomptype()) != (
        RATE,
        1,
        2,
        "NONE",
    ):
        raise ValueError("输入需为 16 kHz 单声道、16 位 PCM WAV")
    await send(ws, "listen", rate=RATE, channels=1, format="pcm_s16le")
    ready = json.loads(await ws.recv())
    if ready["type"] != "ready":
        raise ValueError("服务端没有接受本轮请求")
    turn = ready["turn"]
    print("ready", turn[:8], flush=True)
    async with asyncio.TaskGroup() as tasks:
        tasks.create_task(stream_input(ws, source, turn, cancel_ms, realtime=realtime))
        while True:
            event = json.loads(await ws.recv())
            if event.get("turn") != turn:
                raise ValueError("响应与本轮不匹配")
            kind = event["type"]
            if kind == "draft":
                print("draft", event["text"], flush=True)
            elif kind == "result":
                print("heard", event["heard"], flush=True)
                print("intent", event["intent"], flush=True)
                print("reply", event["reply"], flush=True)
                if card := event.get("card"):
                    print("card", card["title"], card["value"], flush=True)
                await send(ws, "rendered", turn=turn)
            elif kind == "speech":
                data = await ws.recv()
                if not isinstance(data, bytes) or len(data) != event["bytes"]:
                    raise ValueError("音频不完整")
                save_wave(output, data)
                print("speech_saved", output, len(data), "bytes", flush=True)
            elif kind in ("done", "cancelled"):
                print(kind, flush=True)
                return
            else:
                raise ValueError(f"未知的响应类型 {kind}")


async def main(args):
    if args.wav.resolve() == args.output.resolve():
        raise ValueError("请使用不同的输入和输出文件")
    url = args.url or f"ws://127.0.0.1:{args.port}/ws"
    parsed = urlparse(url)
    kwargs = {"max_size": 2**20, "compression": None}
    if args.origin:
        kwargs["origin"] = args.origin
    if parsed.scheme == "wss":
        if args.ca:
            kwargs["ssl"] = ssl.create_default_context(cafile=str(args.ca))
        elif args.insecure:
            ctx = ssl.create_default_context()
            ctx.check_hostname = False
            ctx.verify_mode = ssl.CERT_NONE
            kwargs["ssl"] = ctx
    if args.host_ip:
        kwargs["host"] = args.host_ip
        kwargs["port"] = parsed.port or (443 if parsed.scheme == "wss" else 80)
        if parsed.scheme == "wss":
            kwargs["server_hostname"] = parsed.hostname
    async with asyncio.timeout(70):
        async with connect(url, **kwargs) as ws:
            with wave.open(str(args.wav), "rb") as source:
                await talk(ws, source, args.output, args.cancel_ms, realtime=not args.fast)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument(
        "wav",
        type=Path,
        nargs="?",
        default=Path(__file__).with_name("assets") / "example-question.wav",
    )
    p.add_argument("--url", default=None, help="WebSocket URL, e.g. wss://assistant-api.prd.cnn1.vn.cloud.tesla.cn/ws")
    p.add_argument("--port", type=int, default=18765)
    p.add_argument("--output", type=Path, default=Path("/tmp/voice-reply.wav"))
    p.add_argument("--cancel-ms", type=int, help="在传输指定毫秒后取消")
    p.add_argument("--fast", action="store_true", help="不按实时节奏 sleep，快速发送音频")
    p.add_argument("--ca", type=Path, help="用于验证私有 CA 证书的 PEM 路径")
    p.add_argument("--host-ip", default=None, help="直连指定 IP（仍按 URL 主机名发送 Host 与 SNI）")
    p.add_argument("--origin", default=None, help="可选自定义 Origin 请求头")
    p.add_argument("--insecure", action="store_true", help="仅测试用：跳过 TLS 证书校验")
    asyncio.run(main(p.parse_args()))
