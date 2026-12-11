"""Tesla BLE HTTP Proxy vehicle control tools with safety guardrails."""
from __future__ import annotations

import json
import logging
import re
import time
from typing import Any

import requests

LOGGER = logging.getLogger("tesla-voice-service")
MILES_TO_KM = 1.60934
VIN_RE = re.compile(r"^[A-HJ-NPR-Z0-9]{17}$")

CATEGORY_ALIASES = {
    "charge": "charge",
    "charge_state": "charge",
    "battery": "charge",
    "电量": "charge",
    "续航": "charge",
    "充电": "charge",
    "电池": "charge",
    "climate": "climate",
    "climate_state": "climate",
    "hvac": "climate",
    "ac": "climate",
    "空调": "climate",
    "温度": "climate",
    "座椅": "climate",
    "tires": "tires",
    "tire": "tires",
    "tpms": "tires",
    "tire_pressure_state": "tires",
    "胎压": "tires",
    "轮胎": "tires",
    "closures": "closures",
    "closures_state": "closures",
    "doors": "closures",
    "windows": "closures",
    "lock": "closures",
    "门窗": "closures",
    "锁车": "closures",
    "车门": "closures",
    "车窗": "closures",
    "后备箱": "closures",
    "哨兵": "closures",
    "drive": "drive",
    "drive_state": "drive",
    "odometer": "drive",
    "里程": "drive",
    "挡位": "drive",
    "档位": "drive",
    "行驶": "drive",
    "media": "media",
    "media_state": "media",
    "媒体": "media",
    "音乐": "media",
    "音量": "media",
    "software": "software",
    "software_update_state": "software",
    "软件": "software",
    "更新": "software",
    "系统版本": "software",
}

ENDPOINT_MAP = {
    "charge": "charge_state",
    "climate": "climate_state",
    "tires": "tire_pressure_state",
    "closures": "closures_state",
    "drive": "drive_state",
    "media": "media_state",
    "software": "software_update_state",
}


class BLEVehicleController:
    def __init__(
        self,
        enabled: bool,
        proxy_url: str,
        default_vin: str = "",
        confirm_sensitive: bool = True,
        timeout: float = 18.0,
    ):
        self.enabled = enabled and bool(proxy_url.strip())
        self.proxy_url = proxy_url.strip().rstrip("/")
        self.default_vin = default_vin.strip().upper()
        self.confirm_sensitive = confirm_sensitive
        self.timeout = max(5.0, timeout)
        self.session = requests.Session()

    def health_info(self) -> dict[str, Any]:
        return {
            "enabled": self.enabled,
            "proxy_url": self.proxy_url if self.enabled else None,
            "confirm_sensitive": self.confirm_sensitive,
        }

    def resolve_vin(self, vehicle_ctx: dict[str, str] | None) -> str:
        if vehicle_ctx:
            cand = str(vehicle_ctx.get("vin", "")).strip().upper()
            if VIN_RE.match(cand):
                return cand
        if VIN_RE.match(self.default_vin):
            return self.default_vin
        raise ValueError("未识别到有效车辆 VIN")

    def openai_tools(self) -> list[dict[str, Any]]:
        confirm_note = (
            "对 open_front_trunk、open_rear_trunk、unlock_doors、honk_horn 四个敏感动作，"
            "必须先向车主口头确认并得到明确同意后，才能将 confirmed 设为 true 执行。"
            if self.confirm_sensitive
            else "驻车状态下可直接执行。"
        )
        defs = [
            {
                "name": "get_vehicle_status",
                "description": "查询当前特斯拉车辆实时状态：电量续航、充电功率、车内外温度与空调座椅状态、四轮胎压、门窗后备箱与锁车/哨兵状态、档位里程、媒体及软件更新。",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "categories": {
                            "type": "array",
                            "items": {
                                "type": "string",
                                "enum": ["charge", "climate", "tires", "closures", "drive", "media", "software"],
                            },
                        },
                        "wakeup": {"type": "boolean"},
                    },
                    "required": ["categories"],
                },
            },
            {
                "name": "control_climate",
                "description": "控制车内空调、主副驾温度、座椅加热/通风、方向盘加热、自动座椅温控、最大除霜、生物防御、保持/宠物/露营模式、座舱过热保护。",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "action": {
                            "type": "string",
                            "enum": [
                                "ac_on", "ac_off", "set_temps",
                                "seat_heater", "seat_cooler", "steering_wheel_heater", "auto_seat_climate",
                                "defrost_max", "bioweapon_mode", "climate_keeper", "cabin_overheat_protection",
                            ],
                        },
                        "driver_temp": {"type": "number"},
                        "passenger_temp": {"type": "number"},
                        "seat_position": {
                            "type": "string",
                            "enum": ["front_left", "front_right", "rear_left", "rear_center", "rear_right", "all"],
                        },
                        "level": {"type": "integer"},
                        "on": {"type": "boolean"},
                        "keeper_mode": {"type": "string", "enum": ["off", "keep", "dog", "camp"]},
                        "fan_only": {"type": "boolean"},
                    },
                    "required": ["action"],
                },
            },
            {
                "name": "control_body",
                "description": "控制车身部件：车窗留缝透气/关窗、后备箱开/关、前备箱打开、锁车/解锁、哨兵开关、闪灯、鸣笛。" + confirm_note,
                "parameters": {
                    "type": "object",
                    "properties": {
                        "action": {
                            "type": "string",
                            "enum": [
                                "vent_windows", "close_windows",
                                "open_rear_trunk", "close_rear_trunk", "open_front_trunk",
                                "lock_doors", "unlock_doors",
                                "sentry_on", "sentry_off",
                                "flash_lights", "honk_horn",
                            ],
                        },
                        "confirmed": {"type": "boolean"},
                    },
                    "required": ["action"],
                },
            },
            {
                "name": "control_charging",
                "description": "控制充电：开关充电口盖、启停充电、设置充电电量上限（50-100%）与电流（1-48A）。",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "action": {
                            "type": "string",
                            "enum": [
                                "open_charge_port", "close_charge_port",
                                "charge_start", "charge_stop",
                                "set_charge_limit", "set_charging_amps",
                            ],
                        },
                        "percent": {"type": "integer"},
                        "amps": {"type": "integer"},
                    },
                    "required": ["action"],
                },
            },
            {
                "name": "control_media",
                "description": "控制媒体播放与音量：播放/暂停、设音量（0-10）、调高/调低音量、上一曲/下一曲。",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "action": {
                            "type": "string",
                            "enum": ["toggle_playback", "set_volume", "volume_up", "volume_down", "next_track", "prev_track"],
                        },
                        "volume": {"type": "number"},
                    },
                    "required": ["action"],
                },
            },
        ]
        return [{"type": "function", "function": d} for d in defs]

    def _request(self, method: str, path: str, params: dict[str, Any] | None = None, body: dict[str, Any] | None = None) -> Any:
        url = f"{self.proxy_url}{path}"
        try:
            resp = self.session.request(
                method,
                url,
                params=params,
                json=body if body is not None else None,
                timeout=self.timeout,
            )
        except Exception as exc:
            raise RuntimeError(f"蓝牙控车代理连接失败（车辆可能不在蓝牙范围内）: {exc}") from exc
        try:
            data = resp.json()
        except Exception as exc:
            raise RuntimeError(f"蓝牙代理返回异常 HTTP {resp.status_code}") from exc
        inner = data.get("response") or {}
        if not inner.get("result"):
            raise RuntimeError(str(inner.get("reason") or f"HTTP {resp.status_code}"))
        return inner.get("response")

    def execute_tool(self, name: str, raw_args: str, vehicle_ctx: dict[str, str] | None = None) -> str:
        t0 = time.monotonic()
        try:
            args = json.loads(raw_args) if raw_args and raw_args.strip() else {}
            if not isinstance(args, dict):
                args = {}
            out = self._dispatch(name, args, vehicle_ctx)
        except Exception as exc:
            out = {"ok": False, "error": str(exc)}
        text = json.dumps(out, ensure_ascii=False)
        LOGGER.info(
            "ble_tool name=%s elapsed=%dms args=%s result=%s",
            name,
            int((time.monotonic() - t0) * 1000),
            (raw_args or "")[:180],
            text[:280],
        )
        return text

    def _dispatch(self, name: str, args: dict[str, Any], vehicle_ctx: dict[str, str] | None) -> dict[str, Any]:
        if not self.enabled:
            return {"ok": False, "error": "蓝牙控车功能未启用"}
        vin = self.resolve_vin(vehicle_ctx)
        parked = (vehicle_ctx or {}).get("parked", "")

        if name == "get_vehicle_status":
            return self._get_status(vin, args)
        if name == "control_climate":
            return self._control_climate(vin, parked, args)
        if name == "control_body":
            return self._control_body(vin, parked, args)
        if name == "control_charging":
            return self._control_charging(vin, parked, args)
        if name == "control_media":
            return self._control_media(vin, args)
        return {"ok": False, "error": f"不支持的工具: {name}"}

    def _get_status(self, vin: str, args: dict[str, Any]) -> dict[str, Any]:
        cats: list[str] = []
        for item in args.get("categories") or []:
            norm = CATEGORY_ALIASES.get(str(item).strip().lower())
            if norm and norm not in cats:
                cats.append(norm)
        if not cats:
            cats = ["charge", "climate"]
        params: dict[str, Any] = {"endpoints": ",".join(ENDPOINT_MAP[c] for c in cats)}
        if args.get("wakeup"):
            params["wakeup"] = "true"
        vd = self._request("GET", f"/api/1/vehicles/{vin}/vehicle_data", params=params) or {}
        out: dict[str, Any] = {"ok": True, "vin": vin, "units": "距离为公里(km)，温度为摄氏度(°C)，胎压为 bar"}
        for cat in cats:
            sub = vd.get(ENDPOINT_MAP[cat])
            if sub is None:
                continue
            if cat == "charge" and isinstance(sub, dict):
                item = {
                    k: sub[k]
                    for k in (
                        "battery_level", "usable_battery_level", "charging_state",
                        "charge_limit_soc", "charger_power", "charger_actual_current",
                        "charger_voltage", "charge_amps", "minutes_to_full_charge",
                        "charge_port_door_open",
                    )
                    if k in sub
                }
                if isinstance(sub.get("battery_range"), (int, float)) and sub["battery_range"] > 0:
                    item["battery_range_km"] = round(sub["battery_range"] * MILES_TO_KM, 1)
                if isinstance(sub.get("est_battery_range"), (int, float)) and sub["est_battery_range"] > 0:
                    item["est_battery_range_km"] = round(sub["est_battery_range"] * MILES_TO_KM, 1)
                out["charge"] = item
            elif cat == "climate" and isinstance(sub, dict):
                out["climate"] = {
                    k: sub[k]
                    for k in (
                        "is_climate_on", "inside_temp", "outside_temp",
                        "driver_temp_setting", "passenger_temp_setting", "fan_status",
                        "seat_heater_left", "seat_heater_right",
                        "seat_heater_rear_left", "seat_heater_rear_center", "seat_heater_rear_right",
                        "steering_wheel_heater", "is_front_defroster_on", "is_rear_defroster_on",
                        "bioweapon_mode", "climate_keeper_mode",
                    )
                    if k in sub
                }
            elif cat == "drive" and isinstance(sub, dict):
                item = {k: sub[k] for k in ("shift_state", "power") if k in sub}
                if isinstance(sub.get("speed"), (int, float)):
                    item["speed_kmh"] = round(sub["speed"] * MILES_TO_KM, 1)
                if isinstance(sub.get("odometer"), (int, float)) and sub["odometer"] > 0:
                    item["odometer_km"] = round(sub["odometer"] * MILES_TO_KM, 1)
                out["drive"] = item
            else:
                out[cat] = sub
        if "closures" in cats:
            try:
                out["body_controller_state"] = self._request("GET", f"/api/1/vehicles/{vin}/body_controller_state")
            except Exception:
                pass
        return out

    def _post_cmd(self, vin: str, cmd: str, body: dict[str, Any] | None = None) -> None:
        self._request("POST", f"/api/1/vehicles/{vin}/command/{cmd}", params={"wait": "true"}, body=body)

    def _control_climate(self, vin: str, parked: str, args: dict[str, Any]) -> dict[str, Any]:
        action = str(args.get("action", "")).strip().lower()
        if action == "ac_on":
            self._post_cmd(vin, "auto_conditioning_start")
            return {"ok": True, "action": action, "message": "已打开空调"}
        if action == "ac_off":
            self._post_cmd(vin, "auto_conditioning_stop")
            return {"ok": True, "action": action, "message": "已关闭空调"}
        if action == "set_temps":
            if args.get("driver_temp") is None:
                return {"ok": False, "error": "缺少 driver_temp"}
            dt = float(args["driver_temp"])
            pt = float(args["passenger_temp"]) if args.get("passenger_temp") is not None else dt
            if not (15 <= dt <= 28 and 15 <= pt <= 28):
                return {"ok": False, "error": "温度必须在 15 到 28 摄氏度之间"}
            self._post_cmd(vin, "set_temps", {"driver_temp": dt, "passenger_temp": pt})
            return {"ok": True, "action": action, "driver_temp": dt, "passenger_temp": pt}
        if action == "seat_heater":
            seat = str(args.get("seat_position") or "front_left").strip().lower()
            if seat == "all":
                seat = "front_left"
            lvl = int(round(float(args["level"])))
            if not (0 <= lvl <= 3):
                return {"ok": False, "error": "档位必须在 0 到 3 之间"}
            self._post_cmd(vin, "remote_seat_heater_request", {"seat_position": seat, "level": lvl})
            return {"ok": True, "action": action, "seat_position": seat, "level": lvl}
        if action == "seat_cooler":
            seat = str(args.get("seat_position") or "front_left").strip().lower()
            if seat not in ("front_left", "front_right"):
                return {"ok": False, "error": "座椅通风仅支持 front_left 或 front_right"}
            lvl = int(round(float(args["level"])))
            if not (0 <= lvl <= 3):
                return {"ok": False, "error": "档位必须在 0 到 3 之间"}
            self._post_cmd(vin, "remote_seat_cooler_request", {"seat_position": seat, "seat_cooler_level": lvl})
            return {"ok": True, "action": action, "seat_position": seat, "level": lvl}
        if action == "steering_wheel_heater":
            on = bool(args["on"])
            self._post_cmd(vin, "remote_steering_wheel_heater_request", {"on": on})
            return {"ok": True, "action": action, "on": on}
        if action == "auto_seat_climate":
            seat = str(args.get("seat_position") or "all").strip().lower()
            on = bool(args["on"])
            self._post_cmd(vin, "remote_auto_seat_climate_request", {"auto_seat_position": seat, "auto_climate_on": on})
            return {"ok": True, "action": action, "seat_position": seat, "on": on}
        if action == "defrost_max":
            on = bool(args["on"])
            self._post_cmd(vin, "set_preconditioning_max", {"on": on})
            return {"ok": True, "action": action, "on": on}
        if action == "bioweapon_mode":
            on = bool(args["on"])
            self._post_cmd(vin, "set_bioweapon_mode", {"on": on, "manual_override": True})
            return {"ok": True, "action": action, "on": on}
        if action == "climate_keeper":
            mode = str(args.get("keeper_mode") or "").strip().lower()
            if mode not in ("off", "keep", "dog", "camp"):
                return {"ok": False, "error": "keeper_mode 必须为 off/keep/dog/camp"}
            if parked == "false" and mode != "off":
                return {"ok": False, "blocked": "driving", "error": "车辆行驶中禁止开启保持/宠物/露营模式"}
            self._post_cmd(vin, "set_climate_keeper_mode", {"climate_keeper_mode": mode})
            return {"ok": True, "action": action, "keeper_mode": mode}
        if action == "cabin_overheat_protection":
            on = bool(args["on"])
            fan_only = bool(args.get("fan_only", False))
            self._post_cmd(vin, "set_cabin_overheat_protection", {"on": on, "fan_only": fan_only})
            return {"ok": True, "action": action, "on": on, "fan_only": fan_only}
        return {"ok": False, "error": f"不支持的空调动作: {action}"}

    def _control_body(self, vin: str, parked: str, args: dict[str, Any]) -> dict[str, Any]:
        action = str(args.get("action", "")).strip().lower()
        confirmed = bool(args.get("confirmed", False))
        driving_blocked = {
            "open_rear_trunk": "打开后备箱",
            "close_rear_trunk": "关闭后备箱",
            "open_front_trunk": "打开前备箱",
            "unlock_doors": "解锁车门",
            "sentry_on": "开启哨兵模式",
            "sentry_off": "关闭哨兵模式",
            "flash_lights": "闪灯",
            "honk_horn": "鸣笛",
        }
        if parked == "false" and action in driving_blocked:
            return {"ok": False, "blocked": "driving", "error": f"车辆正在行驶中，禁止执行“{driving_blocked[action]}”"}

        sensitive = {
            "open_front_trunk": "打开前备箱（开启后需要手动合上）",
            "open_rear_trunk": "打开后备箱",
            "unlock_doors": "解锁车门",
            "honk_horn": "鸣笛",
        }
        if self.confirm_sensitive and not confirmed and action in sensitive:
            return {
                "ok": False,
                "needs_confirmation": True,
                "action": action,
                "message": f"“{sensitive[action]}”属于敏感操作，请先向车主口头确认，待同意后再以 confirmed=true 调用。",
            }

        mapping: dict[str, tuple[str, dict[str, Any] | None, str]] = {
            "vent_windows": ("window_control", {"command": "vent"}, "已将车窗留缝透气"),
            "close_windows": ("window_control", {"command": "close"}, "已关闭全部车窗"),
            "open_rear_trunk": ("open_trunk", None, "已打开后备箱"),
            "close_rear_trunk": ("close_trunk", None, "已关闭后备箱"),
            "open_front_trunk": ("actuate_trunk", {"which_trunk": "front"}, "已打开前备箱"),
            "lock_doors": ("door_lock", None, "已锁车"),
            "unlock_doors": ("door_unlock", None, "已解锁车门"),
            "sentry_on": ("set_sentry_mode", {"on": True}, "已开启哨兵模式"),
            "sentry_off": ("set_sentry_mode", {"on": False}, "已关闭哨兵模式"),
            "flash_lights": ("flash_lights", None, "已闪灯"),
            "honk_horn": ("honk_horn", None, "已鸣笛"),
        }
        if action not in mapping:
            return {"ok": False, "error": f"不支持的车身动作: {action}"}
        cmd, body, desc = mapping[action]
        self._post_cmd(vin, cmd, body)
        return {"ok": True, "action": action, "message": desc}

    def _control_charging(self, vin: str, parked: str, args: dict[str, Any]) -> dict[str, Any]:
        action = str(args.get("action", "")).strip().lower()
        if parked == "false" and action in ("open_charge_port", "close_charge_port", "charge_start", "charge_stop"):
            return {"ok": False, "blocked": "driving", "error": "车辆正在行驶中，无法操作充电口或启停充电"}
        if action == "open_charge_port":
            self._post_cmd(vin, "charge_port_door_open")
            return {"ok": True, "action": action, "message": "已打开充电口盖"}
        if action == "close_charge_port":
            self._post_cmd(vin, "charge_port_door_close")
            return {"ok": True, "action": action, "message": "已关闭充电口盖"}
        if action == "charge_start":
            self._post_cmd(vin, "charge_start")
            return {"ok": True, "action": action, "message": "已开始充电"}
        if action == "charge_stop":
            self._post_cmd(vin, "charge_stop")
            return {"ok": True, "action": action, "message": "已停止充电"}
        if action == "set_charge_limit":
            pct = int(round(float(args["percent"])))
            if not (50 <= pct <= 100):
                return {"ok": False, "error": "充电上限必须在 50 到 100 之间"}
            self._post_cmd(vin, "set_charge_limit", {"percent": pct})
            return {"ok": True, "action": action, "percent": pct}
        if action == "set_charging_amps":
            amps = int(round(float(args["amps"])))
            if not (1 <= amps <= 48):
                return {"ok": False, "error": "充电电流必须在 1 到 48 安培之间"}
            self._post_cmd(vin, "set_charging_amps", {"charging_amps": amps})
            return {"ok": True, "action": action, "amps": amps}
        return {"ok": False, "error": f"不支持的充电动作: {action}"}

    def _control_media(self, vin: str, args: dict[str, Any]) -> dict[str, Any]:
        action = str(args.get("action", "")).strip().lower()
        if action == "toggle_playback":
            self._post_cmd(vin, "media_toggle_playback")
            return {"ok": True, "action": action, "message": "已切换媒体播放状态"}
        if action == "set_volume":
            vol = float(args["volume"])
            if not (0 <= vol <= 10):
                return {"ok": False, "error": "音量必须在 0 到 10 之间"}
            self._post_cmd(vin, "adjust_volume", {"volume": vol})
            return {"ok": True, "action": action, "volume": vol}
        simple = {
            "volume_up": ("media_volume_up", "已调高音量"),
            "volume_down": ("media_volume_down", "已调低音量"),
            "next_track": ("media_next_track", "已切换到下一曲"),
            "prev_track": ("media_prev_track", "已切换到上一曲"),
        }
        if action in simple:
            cmd, desc = simple[action]
            self._post_cmd(vin, cmd)
            return {"ok": True, "action": action, "message": desc}
        return {"ok": False, "error": f"不支持的媒体动作: {action}"}
