"""通知归档：把手机推送同时存成常驻通知，可在「通知中心」查看。

实现契约：
  - 消费 family_notify 的 ``family_notify_broadcast_completed`` 事件；一次
    广播只归档一次，不再拦截每个收件人的 ``notify.*`` 服务调用；
  - 同一逻辑通知在 10 秒内只归档一次（防重复广播/重试，按 title+message 去重）；
  - 保留 sensor.notification_archive 与 notification_archive.clear；
  - 有 kill switch：/config/.notification_archive_off。
"""
from __future__ import annotations

import hashlib
import logging
import os
import re
import time
from collections.abc import Mapping
from typing import Any

from homeassistant.core import Event, HomeAssistant, ServiceCall, callback
from homeassistant.helpers.storage import Store
from homeassistant.util import dt as dt_util

DOMAIN = "notification_archive"
KILL_FILE = "/config/.notification_archive_off"
STORE_KEY = "notification_archive.history"
STORE_VERSION = 1
MAX_ITEMS = 60
BROADCAST_COMPLETED_EVENT = "family_notify_broadcast_completed"
# 同一次广播只触发一个事件；保留 10 秒窗口以合并重复广播/重试，按标题+正文去重
_DEDUPE_WINDOW = 10.0
_recent: dict[str, float] = {}
_LOGGER = logging.getLogger(__name__)
_SLUG = re.compile(r"[^a-z0-9]+")
_COUNT = 0
_ITEMS: list[dict[str, Any]] = []
_STORE: Store | None = None


def _nid(inner: Mapping[str, Any], title: str, message: str) -> str:
    """常驻通知的稳定 ID：不包含收件人 service，避免扇出时产生多条。"""
    tag = str(inner.get("tag") or "").strip()
    if tag:
        base = _SLUG.sub("-", tag.lower())[:60].strip("-")
        if not base:
            base = hashlib.sha1(tag.encode()).hexdigest()[:16]
    else:
        base = hashlib.sha1(f"{title}|{message}".encode()).hexdigest()[:16]
    return f"na_{base}"[:120]


def _publish(hass: HomeAssistant) -> None:
    """把归档状态写到传感器：state=最后一条时间，attributes.items=列表。"""
    last = _ITEMS[0]["ts"] if _ITEMS else ""
    hass.states.async_set(
        "sensor.notification_archive",
        last or "empty",
        {
            "installed": True,
            "count": _COUNT,
            "kept": len(_ITEMS),
            "friendly_name": "通知归档",
            "icon": "mdi:bell-badge-outline",
            "last_title": _ITEMS[0]["title"] if _ITEMS else "",
            "items": _ITEMS,
        },
    )


async def async_setup(hass: HomeAssistant, config: dict[str, Any]) -> bool:
    global _STORE, _ITEMS, _COUNT
    if os.path.exists(KILL_FILE):
        _LOGGER.warning("通知归档：检测到 %s，不接管", KILL_FILE)
        return True

    _STORE = Store(hass, STORE_VERSION, STORE_KEY)
    try:
        saved = await _STORE.async_load()
        if isinstance(saved, dict):
            _ITEMS = list(saved.get("items") or [])[:MAX_ITEMS]
            _COUNT = int(saved.get("count") or 0)
    except Exception as exc:  # noqa: BLE001
        _LOGGER.debug("读取归档失败: %s", exc)

    @callback
    def _on_broadcast_completed(event: Event) -> None:
        """Record one completed family_notify broadcast, not every recipient call."""
        if os.path.exists(KILL_FILE):
            return
        payload = event.data
        if not isinstance(payload, Mapping):
            return
        title = str(payload.get("title") or "Home Assistant")
        raw_data = payload.get("data")
        inner = raw_data if isinstance(raw_data, Mapping) else {}
        message = str(payload.get("message") or inner.get("message") or "")
        if not message:
            return
        service_data = {
            "title": title,
            "message": message,
            "data": dict(inner),
        }
        hass.async_create_task(
            _mirror(hass, "family_notify.broadcast", service_data)
        )

    @callback
    def _clear(call: ServiceCall) -> None:
        global _ITEMS, _COUNT
        _ITEMS = []
        _COUNT = 0
        _publish(hass)
        if _STORE is not None:
            hass.async_create_task(
                _STORE.async_save({"items": [], "count": 0})
            )

    hass.bus.async_listen(BROADCAST_COMPLETED_EVENT, _on_broadcast_completed)
    hass.services.async_register(DOMAIN, "clear", _clear)
    _publish(hass)
    _LOGGER.info("通知归档已就绪：监听 family_notify 广播完成事件并归档")
    return True


async def _mirror(
    hass: HomeAssistant,
    service: str,
    service_data: Mapping[str, Any],
) -> None:
    global _COUNT
    title = str(service_data.get("title") or "Home Assistant")
    raw_data = service_data.get("data")
    inner: Mapping[str, Any] = (
        raw_data if isinstance(raw_data, Mapping) else {}
    )
    message = str(service_data.get("message") or inner.get("message") or "")
    if not message:
        return

    # 先做进程内去重，再创建常驻通知；这样 family_notify 对 N 个收件人的
    # N 次 notify 调用只会产生一条常驻通知和一条归档。
    key = hashlib.sha1(f"{title}|{message}".encode()).hexdigest()
    now = time.monotonic()
    for existing_key, ts in list(_recent.items()):
        if now - ts > _DEDUPE_WINDOW:
            _recent.pop(existing_key, None)
    if key in _recent:
        return
    _recent[key] = now

    # 只读归档；不注入/修改 clickAction、url 等调用方参数。
    # 这些 UI 默认值由 script.notify_me 在请求构造时提供。
    await hass.services.async_call(
        "persistent_notification",
        "create",
        {
            "title": title,
            "message": message,
            "notification_id": _nid(inner, title, message),
        },
        blocking=False,
    )

    _COUNT += 1
    _ITEMS.insert(
        0,
        {
            "ts": dt_util.now().strftime("%Y-%m-%d %H:%M:%S"),
            "title": title,
            "message": message[:500],
            "service": service,
            "tag": str(inner.get("tag") or ""),
            "channel": str(inner.get("channel") or ""),
        },
    )
    del _ITEMS[MAX_ITEMS:]
    _publish(hass)
    if _STORE is not None:
        await _STORE.async_save({"items": _ITEMS, "count": _COUNT})
