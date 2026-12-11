"""Home Assistant whitelist smart-home control tools (supports REST Token and MCP transports)."""
from __future__ import annotations

import json
import logging
import os
from pathlib import Path
import threading
import time
from typing import Any
from urllib.parse import quote

import requests

LOGGER = logging.getLogger("tesla-voice-service")


def _split_entity_service(ref: str, default_domain: str) -> tuple[str, str]:
    ref = ref.strip()
    if "." in ref:
        dom, svc = ref.split(".", 1)
        if dom and svc:
            return dom, svc
    return default_domain, ref


def _normalize_action(raw: str) -> str:
    s = raw.strip().lower()
    mapping = {
        "open": "open",
        "打开": "open",
        "开门": "open",
        "close": "close",
        "关闭": "close",
        "关上": "close",
        "关门": "close",
        "turn_on": "turn_on",
        "on": "turn_on",
        "开": "turn_on",
        "turn_off": "turn_off",
        "off": "turn_off",
        "关": "turn_off",
        "run": "run",
        "trigger": "run",
        "execute": "run",
        "执行": "run",
        "toggle": "toggle",
        "切换": "toggle",
    }
    return mapping.get(s, s)


def _parse_last_sse_json(raw: bytes) -> dict[str, Any] | None:
    last: dict[str, Any] | None = None
    buf: list[str] = []

    def flush():
        nonlocal last, buf
        if not buf:
            return
        data = "\n".join(buf)
        buf = []
        try:
            obj = json.loads(data)
            if isinstance(obj, dict):
                last = obj
        except Exception:
            pass

    for line in raw.decode("utf-8", errors="ignore").splitlines():
        if line.startswith("data:"):
            buf.append(line[5:].lstrip())
        elif not line.strip():
            flush()
    flush()
    return last


class _HAInstanceConn:
    def __init__(
        self,
        inst_id: str,
        name: str,
        transport: str,
        timeout: float,
        rest_url: str = "",
        token: str = "",
        mcp_url: str = "",
    ):
        self.id = inst_id
        self.name = name
        self.transport = transport
        self.timeout = timeout
        self.rest_url = rest_url.rstrip("/")
        self.token = token
        self.mcp_url = mcp_url
        self.session = requests.Session()
        self._mcp_lock = threading.Lock()
        self._mcp_sid = ""
        self._rpc_id = 0

    def _next_id(self) -> int:
        self._rpc_id += 1
        return self._rpc_id

    def get_state(self, entity_id: str) -> dict[str, Any]:
        if self.transport == "rest":
            url = f"{self.rest_url}/api/states/{quote(entity_id, safe='')}"
            resp = self.session.get(
                url,
                headers={"Authorization": f"Bearer {self.token}"},
                timeout=self.timeout,
            )
            if resp.status_code != 200:
                raise RuntimeError(f"Home Assistant 查询状态失败 (HTTP {resp.status_code})")
            return resp.json()
        return self._mcp_get_state(entity_id)

    def call_service(
        self,
        domain: str,
        service: str,
        entity_id: str = "",
        data: dict[str, Any] | None = None,
        return_response: bool = False,
    ) -> dict[str, Any]:
        if self.transport == "rest":
            url = f"{self.rest_url}/api/services/{quote(domain, safe='')}/{quote(service, safe='')}"
            if return_response:
                url += "?return_response=true"
            body = dict(data or {})
            if entity_id:
                body["entity_id"] = entity_id
            resp = self.session.post(
                url,
                headers={
                    "Authorization": f"Bearer {self.token}",
                    "Content-Type": "application/json",
                },
                json=body,
                timeout=self.timeout,
            )
            if not (200 <= resp.status_code < 300):
                raise RuntimeError(f"Home Assistant 服务执行失败 (HTTP {resp.status_code})")
            if not return_response or not resp.content.strip():
                return {}
            parsed = resp.json()
            if isinstance(parsed, dict) and isinstance(parsed.get("service_response"), dict):
                return parsed["service_response"]
            return parsed if isinstance(parsed, dict) else {}
        return self._mcp_call_service(domain, service, entity_id, data, return_response)

    def _mcp_post(self, sid: str, payload: dict[str, Any]) -> tuple[dict[str, Any] | None, str, int]:
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
        }
        if sid:
            headers["mcp-session-id"] = sid
        resp = self.session.post(self.mcp_url, headers=headers, json=payload, timeout=self.timeout)
        new_sid = resp.headers.get("mcp-session-id", "").strip() or sid
        if not resp.content.strip():
            return None, new_sid, resp.status_code
        ct = resp.headers.get("Content-Type", "").lower()
        if "text/event-stream" in ct:
            return _parse_last_sse_json(resp.content), new_sid, resp.status_code
        return resp.json(), new_sid, resp.status_code

    def _mcp_init_locked(self) -> str:
        _, sid, status = self._mcp_post(
            "",
            {
                "jsonrpc": "2.0",
                "id": self._next_id(),
                "method": "initialize",
                "params": {
                    "protocolVersion": "2024-11-05",
                    "capabilities": {},
                    "clientInfo": {"name": "tesla-voice-service", "version": "1.0"},
                },
            },
        )
        if not (200 <= status < 300):
            raise RuntimeError(f"Home Assistant({self.name}) MCP 初始化失败 (HTTP {status})")
        self._mcp_sid = sid
        try:
            self._mcp_post(sid, {"jsonrpc": "2.0", "method": "notifications/initialized"})
        except Exception:
            pass
        return sid

    def _mcp_call_tool(self, tool_name: str, arguments: dict[str, Any]) -> str:
        with self._mcp_lock:
            sid = self._mcp_sid or self._mcp_init_locked()
            req = {
                "jsonrpc": "2.0",
                "id": self._next_id(),
                "method": "tools/call",
                "params": {"name": tool_name, "arguments": arguments},
            }
            try:
                obj, _, status = self._mcp_post(sid, req)
            except Exception:
                obj, status = None, 0
            if obj is None or status in (0, 400, 404, 410):
                self._mcp_sid = ""
                sid = self._mcp_init_locked()
                req["id"] = self._next_id()
                obj, _, status = self._mcp_post(sid, req)
        if not (200 <= status < 300) or not isinstance(obj, dict):
            raise RuntimeError(f"Home Assistant({self.name}) MCP 调用失败 (HTTP {status})")
        if isinstance(obj.get("error"), dict):
            raise RuntimeError(f"Home Assistant({self.name}) MCP 错误: {obj['error'].get('message')}")
        res = obj.get("result") or {}
        texts = [c.get("text", "") for c in (res.get("content") or []) if c.get("type") == "text"]
        text = "\n".join(texts)
        if res.get("isError"):
            raise RuntimeError(f"Home Assistant({self.name}) 执行异常: {text[:160]}")
        return text

    def _mcp_get_state(self, entity_id: str) -> dict[str, Any]:
        text = self._mcp_call_tool("ha_get_state", {"entity_id": entity_id})
        payload = json.loads(text)
        data = payload.get("data") if isinstance(payload, dict) else None
        if isinstance(data, dict):
            states = data.get("states")
            if isinstance(states, dict) and isinstance(states.get(entity_id), dict):
                return states[entity_id]
            if data.get("entity_id") == entity_id or "state" in data:
                return data
        if isinstance(payload, dict) and "state" in payload:
            return payload
        raise RuntimeError(f"未在 Home Assistant 中找到实体 {entity_id}")

    def _mcp_call_service(
        self,
        domain: str,
        service: str,
        entity_id: str,
        data: dict[str, Any] | None,
        return_response: bool,
    ) -> dict[str, Any]:
        args: dict[str, Any] = {
            "domain": domain,
            "service": service,
            "return_response": return_response,
        }
        if entity_id:
            args["entity_id"] = entity_id
        if data:
            args["data"] = data
        text = self._mcp_call_tool("ha_call_service", args)
        try:
            payload = json.loads(text)
        except Exception:
            return {}
        if isinstance(payload, dict) and payload.get("success") is False:
            raise RuntimeError(str(payload.get("error") or payload.get("message") or text[:160]))
        if isinstance(payload, dict) and isinstance(payload.get("service_response"), dict):
            return payload["service_response"]
        return payload if isinstance(payload, dict) else {}


class HomeAssistantController:
    def __init__(self, enabled: bool, devices_file: str, timeout: float = 12.0):
        self.enabled = False
        self.devices_file = devices_file.strip()
        self.timeout = max(4.0, timeout)
        self.instances: dict[str, _HAInstanceConn] = {}
        self.devices: dict[str, dict[str, Any]] = {}
        self.device_order: list[str] = []
        self._cooldown_lock = threading.Lock()
        self._last_exec: dict[str, float] = {}

        if not enabled or not self.devices_file:
            return
        path = Path(self.devices_file)
        if not path.is_file():
            LOGGER.warning("HA_DEVICES_FILE not found: %s", self.devices_file)
            return
        try:
            schema = json.loads(path.read_text(encoding="utf-8"))
        except Exception as exc:
            LOGGER.warning("Failed to parse HA_DEVICES_FILE %s: %s", self.devices_file, exc)
            return

        for inst_id, icfg in (schema.get("instances") or {}).items():
            rest_url = str(icfg.get("rest_url") or "").strip()
            token_env = str(icfg.get("token_env") or "").strip()
            mcp_env = str(icfg.get("mcp_url_env") or "").strip()
            token = os.environ.get(token_env, "").strip() if token_env else ""
            mcp_url = os.environ.get(mcp_env, "").strip() if mcp_env else ""
            name = str(icfg.get("name") or inst_id).strip()
            if rest_url and token:
                self.instances[inst_id] = _HAInstanceConn(
                    inst_id, name, "rest", self.timeout, rest_url=rest_url, token=token
                )
            elif mcp_url:
                self.instances[inst_id] = _HAInstanceConn(
                    inst_id, name, "mcp", self.timeout, mcp_url=mcp_url
                )
            else:
                LOGGER.warning("HA instance %s skipped (no token/mcp env)", inst_id)

        for key, dev in (schema.get("devices") or {}).items():
            inst_id = str(dev.get("instance") or "")
            if inst_id not in self.instances:
                continue
            d = dict(dev)
            d.setdefault("name", key)
            d.setdefault("open_state", "on")
            d.setdefault("closed_state", "off")
            d.setdefault("cooldown_sec", 6)
            d.setdefault("confirm", False)
            self.devices[key] = d
        self.device_order = sorted(self.devices.keys())
        self.enabled = len(self.devices) > 0

    def health_info(self) -> dict[str, Any]:
        return {
            "enabled": self.enabled,
            "devices": self.device_order,
            "instances": {k: v.transport for k, v in self.instances.items()},
        }

    def device_summary_text(self) -> str:
        parts = []
        for k in self.device_order:
            d = self.devices[k]
            s = f"{d['name']}({k})"
            if d.get("confirm"):
                s += "[需口头确认]"
            parts.append(s)
        return "、".join(parts)

    def handles_tool(self, name: str) -> bool:
        return name in ("query_home_device", "control_home_device")

    def openai_tools(self) -> list[dict[str, Any]]:
        if not self.enabled:
            return []
        desc_items = []
        for k in self.device_order:
            d = self.devices[k]
            aliases = d.get("aliases") or []
            alias_s = f"({'/'.join(aliases)})" if aliases else ""
            desc_items.append(f"{k}={d['name']}{alias_s}")
        dev_help = "白名单家居设备标识，可选：" + "；".join(desc_items)
        defs = [
            {
                "name": "query_home_device",
                "description": f"查询已接入 Home Assistant 白名单家居设备的实时状态。{dev_help}",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "device": {"type": "string", "enum": self.device_order, "description": dev_help}
                    },
                    "required": ["device"],
                },
            },
            {
                "name": "control_home_device",
                "description": (
                    f"控制已接入 Home Assistant 白名单家居设备（幂等安全控制，不支持盲目 toggle）。{dev_help}。"
                    "大门类设备必须明确传 open 或 close，系统会自动核验门磁状态，已处于目标态时不重复触发。"
                ),
                "parameters": {
                    "type": "object",
                    "properties": {
                        "device": {"type": "string", "enum": self.device_order, "description": dev_help},
                        "action": {"type": "string", "enum": ["open", "close", "turn_on", "turn_off", "run"]},
                        "confirmed": {"type": "boolean"},
                    },
                    "required": ["device", "action"],
                },
            },
        ]
        return [{"type": "function", "function": d} for d in defs]

    def _resolve_device(self, raw: str) -> tuple[str, dict[str, Any]] | None:
        q = (raw or "").strip()
        if not q and len(self.device_order) == 1:
            k = self.device_order[0]
            return k, self.devices[k]
        ql = q.lower()
        if ql in self.devices:
            return ql, self.devices[ql]
        for k in self.device_order:
            d = self.devices[k]
            if k.lower() == ql or str(d.get("name", "")).lower() == ql:
                return k, d
            for a in d.get("aliases") or []:
                if str(a).strip().lower() == ql:
                    return k, d
        for k in self.device_order:
            d = self.devices[k]
            name = str(d.get("name", ""))
            if name and name in q:
                return k, d
            for a in d.get("aliases") or []:
                a_s = str(a).strip()
                if a_s and a_s in q:
                    return k, d
        return None

    def execute_tool(self, name: str, raw_args: str) -> str:
        if not self.enabled:
            return json.dumps({"ok": False, "error": "Home Assistant 控家功能未启用"}, ensure_ascii=False)
        t0 = time.monotonic()
        try:
            args = json.loads(raw_args) if raw_args and raw_args.strip() else {}
            if not isinstance(args, dict):
                args = {}
        except Exception as exc:
            return json.dumps({"ok": False, "error": f"参数解析失败: {exc}"}, ensure_ascii=False)

        try:
            if name == "query_home_device":
                res = self._exec_query(args)
            elif name == "control_home_device":
                res = self._exec_control(args)
            else:
                res = {"ok": False, "error": f"未知 Home Assistant 工具: {name}"}
        except Exception as exc:
            res = {"ok": False, "error": str(exc)}

        LOGGER.info(
            "ha-tool name=%s ok=%s dur=%dms args=%s",
            name,
            res.get("ok"),
            int((time.monotonic() - t0) * 1000),
            (raw_args or "")[:160],
        )
        return json.dumps(res, ensure_ascii=False)

    def _exec_query(self, args: dict[str, Any]) -> dict[str, Any]:
        resolved = self._resolve_device(str(args.get("device") or ""))
        if not resolved:
            return {"ok": False, "error": f"未在白名单中找到设备，可选：{self.device_summary_text()}"}
        key, dev = resolved
        inst = self.instances[dev["instance"]]
        entity = str(dev.get("state_entity") or dev.get("entity_id") or "").strip()
        if not entity:
            return {"ok": False, "device": key, "name": dev["name"], "error": "该设备未配置状态传感器"}
        st = inst.get_state(entity)
        raw_state = str(st.get("state", "")).strip().lower()
        out: dict[str, Any] = {
            "ok": True,
            "device": key,
            "name": dev["name"],
            "instance": inst.name,
            "entity_id": entity,
            "raw_state": st.get("state"),
            "last_changed": st.get("last_changed", ""),
        }
        if dev.get("kind") == "idempotent_gate":
            if raw_state == str(dev.get("open_state", "on")).lower():
                out["state"] = "open"
                out["message"] = f"{dev['name']}当前处于打开状态"
            elif raw_state == str(dev.get("closed_state", "off")).lower():
                out["state"] = "closed"
                out["message"] = f"{dev['name']}当前处于关闭状态"
            else:
                out["state"] = "unavailable"
                out["message"] = f"{dev['name']}门磁状态异常（{st.get('state')}），无法确认开关状态"
            return out
        out["state"] = raw_state
        out["message"] = f"{dev['name']}当前状态为 {st.get('state')}"
        return out

    def _exec_control(self, args: dict[str, Any]) -> dict[str, Any]:
        resolved = self._resolve_device(str(args.get("device") or ""))
        if not resolved:
            return {"ok": False, "error": f"未在白名单中找到设备，可选：{self.device_summary_text()}"}
        key, dev = resolved
        action = _normalize_action(str(args.get("action") or ""))
        if action == "toggle":
            return {"ok": False, "device": key, "name": dev["name"], "error": "出于安全限制不支持盲目 toggle，请明确指定打开或关闭"}
        if dev.get("confirm") and not bool(args.get("confirmed", False)):
            return {
                "ok": False,
                "needs_confirmation": True,
                "device": key,
                "name": dev["name"],
                "action": action,
                "message": f"控制{dev['name']}属于敏感操作，请先向用户口头确认，同意后传 confirmed=true 再调用。",
            }

        inst = self.instances[dev["instance"]]
        kind = str(dev.get("kind") or "")
        if kind == "idempotent_gate":
            if action in ("open", "turn_on"):
                action = "open"
            elif action in ("close", "turn_off"):
                action = "close"
            else:
                return {"ok": False, "device": key, "name": dev["name"], "error": f"{dev['name']}仅支持 open 或 close"}

            idem_script = str(dev.get("idempotent_script") or "").strip()
            if idem_script:
                dom, svc = _split_entity_service(idem_script, "script")
                sr = inst.call_service(dom, svc, data={"target_action": action}, return_response=True)
                executed = bool(sr.get("executed", False))
                if executed:
                    with self._cooldown_lock:
                        self._last_exec[key] = time.monotonic()
                out = {
                    "ok": bool(sr.get("ok", True)),
                    "device": key,
                    "name": dev["name"],
                    "action": action,
                    "executed": executed,
                }
                for f in ("state", "previous_state", "cooldown", "message"):
                    if f in sr:
                        out[f] = sr[f]
                out.setdefault("message", f"已触发{'打开' if action == 'open' else '关闭'}{dev['name']}" if executed else f"{dev['name']}未重复操作")
                return out

            state_entity = str(dev.get("state_entity") or "").strip()
            toggle_script = str(dev.get("toggle_script") or "").strip()
            st = inst.get_state(state_entity)
            raw_state = str(st.get("state", "")).strip().lower()
            open_v = str(dev.get("open_state", "on")).lower()
            closed_v = str(dev.get("closed_state", "off")).lower()
            if raw_state not in (open_v, closed_v):
                return {"ok": False, "executed": False, "device": key, "name": dev["name"], "state": st.get("state"), "message": f"{dev['name']}门磁状态异常，未操作"}
            is_open = raw_state == open_v
            if action == "open" and is_open:
                return {"ok": True, "executed": False, "device": key, "name": dev["name"], "state": "open", "message": f"{dev['name']}目前已经是打开状态，未重复操作"}
            if action == "close" and not is_open:
                return {"ok": True, "executed": False, "device": key, "name": dev["name"], "state": "closed", "message": f"{dev['name']}目前已经是关闭状态，未重复操作"}
            cooldown = float(dev.get("cooldown_sec", 6))
            with self._cooldown_lock:
                last = self._last_exec.get(key, 0.0)
                if time.monotonic() - last < cooldown:
                    return {"ok": True, "executed": False, "cooldown": True, "device": key, "name": dev["name"], "message": f"{dev['name']}刚刚操作过，正在动作中，请稍候"}
                self._last_exec[key] = time.monotonic()
            dom, svc = _split_entity_service(toggle_script, "script")
            inst.call_service(dom, svc, return_response=False)
            return {"ok": True, "executed": True, "device": key, "name": dev["name"], "action": action, "message": f"已触发{'打开' if action == 'open' else '关闭'}{dev['name']}"}

        if kind == "cover":
            svc = "open_cover" if action in ("open", "turn_on") else ("close_cover" if action in ("close", "turn_off") else "")
            if not svc:
                return {"ok": False, "device": key, "error": f"不支持的动作: {action}"}
            inst.call_service("cover", svc, entity_id=str(dev.get("entity_id") or ""))
            return {"ok": True, "executed": True, "device": key, "name": dev["name"], "message": f"已{'打开' if svc == 'open_cover' else '关闭'}{dev['name']}"}

        if kind in ("switch", "light"):
            svc = "turn_on" if action in ("turn_on", "open") else ("turn_off" if action in ("turn_off", "close") else "")
            if not svc:
                return {"ok": False, "device": key, "error": f"不支持的动作: {action}"}
            inst.call_service(kind, svc, entity_id=str(dev.get("entity_id") or ""))
            return {"ok": True, "executed": True, "device": key, "name": dev["name"], "message": f"已{'打开' if svc == 'turn_on' else '关闭'}{dev['name']}"}

        if kind == "scene":
            inst.call_service("scene", "turn_on", entity_id=str(dev.get("entity_id") or ""))
            return {"ok": True, "executed": True, "device": key, "name": dev["name"], "message": f"已执行场景{dev['name']}"}

        if kind == "script":
            dom, svc = _split_entity_service(str(dev.get("entity_id") or ""), "script")
            inst.call_service(dom, svc)
            return {"ok": True, "executed": True, "device": key, "name": dev["name"], "message": f"已执行{dev['name']}"}

        return {"ok": False, "device": key, "error": f"不支持的设备类型: {kind}"}
