from __future__ import annotations

import asyncio
import logging
import re
from typing import Any
from urllib.parse import urlparse

from .bale import BaleClient, extract_message_id
from .config import BaleConfig, Settings, TenantConfig, normalize_source
from .db import AsyncDB
from .errors import PermanentError
from .ingest import format_report, report
from .logging_setup import redact

logger = logging.getLogger(__name__)


def normalize_destination(value: str) -> str:
    raw = value.strip()
    if not raw:
        raise ValueError("شناسه مقصد خالی است")
    if raw.startswith(("https://ble.ir/", "http://ble.ir/", "ble.ir/")):
        parsed = urlparse(raw if "://" in raw else "https://" + raw)
        slug = parsed.path.strip("/").split("/", 1)[0]
        if not slug:
            raise ValueError("پیوند کانال بله معتبر نیست")
        raw = "@" + slug.lstrip("@")
    if raw.startswith("@"):
        if not re.fullmatch(r"@[A-Za-z0-9_]{3,64}", raw):
            raise ValueError("نام کاربری مقصد معتبر نیست")
        return raw
    if re.fullmatch(r"-?\d{5,24}", raw):
        return raw
    raise ValueError("شناسه مقصد باید @username، پیوند ble.ir یا شناسه عددی باشد")


class BaleControlBot:
    """One persistent control-bot poller. Route edits are stored in the relay SQLite DB."""

    def __init__(self, settings: Settings, db: AsyncDB, source: Any,
                 tenants: list[TenantConfig], runtimes: dict[str, Any]) -> None:
        self.settings = settings
        self.db = db
        self.source = source
        self.tenants = {tenant.id: tenant for tenant in tenants}
        self.runtimes = runtimes
        self.admin_ids = {int(value) for value in settings.bale_control_admin_ids}
        cfg = BaleConfig(
            token=settings.bale_control_token,
            chat_id=settings.bale_control_chat_id,
            timeout_seconds=45.0,
        )
        self.client = BaleClient(cfg)
        self._stop = asyncio.Event()
        self._task: asyncio.Task | None = None
        self._panel_lock = asyncio.Lock()

    async def start(self) -> None:
        if not self.settings.bale_control_enabled:
            return
        self._stop.clear()
        await self._render_panel("home")
        self._task = asyncio.create_task(self._poll_updates(), name="bale-control-poller")
        logger.info("Bale control panel started")

    async def stop(self) -> None:
        self._stop.set()
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None

    async def _poll_updates(self) -> None:
        logging.info('CONTROL_DIAG: poller started')
        while not self._stop.is_set():
            try:
                offset = await self.db.get_control_offset()
                updates = await self.client.get_updates(offset=offset, timeout=5)
                for update in updates:
                    update_id = int(update.get("update_id", -1))
                    if update_id < 0 or await self.db.is_control_update_processed(update_id):
                        continue
                    try:
                        await self._handle_update(update)
                    except asyncio.CancelledError:
                        raise
                    except PermanentError as exc:
                        logger.warning(
                            "Dropping permanently rejected control update %s: %s",
                            update_id, redact(str(exc))[:220],
                        )
                    except Exception as exc:
                        # A bad callback/message must not block every later update.
                        error_text = redact(str(exc))[:220]
                        callback = update.get("callback_query") or {}
                        message = update.get("message") or {}
                        sender = callback.get("from") or message.get("from") or {}
                        user_id = sender.get("id")
                        logger.warning(
                            "Control update %s failed; advancing offset to avoid a stuck queue: %s",
                            update_id, error_text,
                        )
                        if self._is_admin(user_id):
                            try:
                                await self._send_private(
                                    str(int(user_id)),
                                    "⚠️ اجرای این عملیات ناموفق شد.\n"
                                    f"علت: {error_text}\n"
                                    "می‌توانی دوباره از /panel یا دستور مربوطه استفاده کنی.",
                                )
                            except Exception as notify_exc:
                                logger.warning(
                                    "Could not notify admin about failed control update: %s",
                                    redact(str(notify_exc))[:160],
                                )
                    # Advance after every handled or rejected update.
                    await self.db.mark_control_update(update_id)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                error_text = redact(str(exc))[:240]
                stale_query = "query is too old" in error_text.lower() or "query id is invalid" in error_text.lower()
                logger.warning("Bale control update loop error (stale_query=%s): %s", stale_query, error_text)
                delay = 15.0 if stale_query else 5.0
                try:
                    await asyncio.wait_for(self._stop.wait(), timeout=delay)
                except asyncio.TimeoutError:
                    pass

    async def _handle_update(self, update: dict[str, Any]) -> None:
        callback = update.get("callback_query")
        if isinstance(callback, dict):
            await self._handle_callback(callback)
            return
        message = update.get("message")
        if isinstance(message, dict):
            await self._handle_message(message)

    def _is_admin(self, user_id: Any) -> bool:
        try:
            return int(user_id) in self.admin_ids
        except (TypeError, ValueError):
            return False

    async def _handle_message(self, message: dict[str, Any]) -> None:
        sender = message.get("from") or {}
        user_id = sender.get("id")
        if not self._is_admin(user_id):
            return
        chat = message.get("chat") or {}
        if chat.get("type") != "private":
            return
        uid = str(int(user_id))
        chat_id = str(chat.get("id", ""))
        if not chat_id:
            return
        text = str(message.get("text") or "").strip()
        if text.startswith("/start"):
            await self.db.save_control_user(uid, chat_id)
            await self.client.send_message(
                chat_id,
                "✅ دسترسی مدیر تأیید شد.\n"
                f"شناسه کاربری شما: `{uid}`\n\n"
                "برای راهنمای دستورات مدیریتی /help را بزنید.\\n"
            )
            return
        parts_text = text.split()
        cmd = parts_text[0].split("@")[0].lower() if parts_text else ""
        args = parts_text[1:] if parts_text else []
        if cmd == "/panel":
            await self._render_panel("home")
            await self.client.send_message(chat_id, "پنل اصلی در کانال مدیریت به‌روزرسانی شد.")
            return
        if cmd == "/help":
            await self.client.send_message(chat_id,
                "🎛 دستورات مدیریت رله\\n"
                "/panel — پنل اصلی\\n/routes — فهرست مسیرها\\n"
                "/add — افزودن مسیر\\n/source ID — تغییر مبدأ\\n"
                "/destination ID — تغییر مقصد\\n/edit ID — راهنمای ویرایش\\n"
                "/pause ID و /resume ID — توقف/فعال‌سازی\\n"
                "/pauseall و /resumeall — کنترل همه مسیرها\\n"
                "/delete ID — بایگانی مسیر\\n/status — آمار\\n"
                "/retry [ID] — تلاش مجدد ناموفق‌ها (همه یا یک مسیر)\\n/test ID — تست واقعی ارسال در مقصد\\n/whoami — شناسه مدیر\\n/cancel — لغو عملیات")
            return
        if cmd == "/routes":
            routes = await self.db.list_routes()
            if not routes:
                await self.client.send_message(chat_id, "هنوز مسیری ثبت نشده است.")
            else:
                lines = ["📋 مسیرها"]
                for r in routes:
                    lines.append(f"ID: {r['route_id']} | {'فعال' if r['enabled'] else 'متوقف'}\\n"
                                 f"📥 {r['source']}\\n📤 {r['destination_chat_id']}\\n🏷 {r['tenant_id']}")
                await self.client.send_message(chat_id, "\\n\\n".join(lines)[:3900])
            return
        if cmd == "/add":
            if len(self.tenants) == 1:
                tenant_id = next(iter(self.tenants))
                await self.db.save_control_session(uid, "source", {"tenant_id": tenant_id})
                await self.client.send_message(chat_id, "مبدأ تلگرام را بفرست. برای لغو /cancel")
            else:
                rows = [[{"text": tid, "callback_data": f"tenant:{tid}"}] for tid in sorted(self.tenants)]
                await self.db.save_control_session(uid, "tenant", {})
                await self.client.send_message(chat_id, "Tenant را انتخاب کن:", {"inline_keyboard": rows})
            return
        if cmd in {"/source", "/destination"}:
            if len(args) != 1:
                await self.client.send_message(chat_id, f"استفاده: {cmd} ROUTE_ID")
                return
            route = await self.db.get_route(args[0])
            if not route:
                await self.client.send_message(chat_id, "مسیر پیدا نشد.")
                return
            stage = "edit_source" if cmd == "/source" else "edit_destination"
            await self.db.save_control_session(uid, stage, {"route_id": args[0]})
            await self.client.send_message(chat_id, "مقدار جدید را بفرست. برای لغو /cancel")
            return
        if cmd == "/edit":
            if len(args) != 1:
                await self.client.send_message(chat_id, "استفاده: /edit ROUTE_ID")
                return
            route = await self.db.get_route(args[0])
            if not route:
                await self.client.send_message(chat_id, "مسیر پیدا نشد.")
                return
            keyboard = {"inline_keyboard": [[
                {"text": "✏️ تغییر مبدأ", "callback_data": f"edit_source:{args[0]}"},
                {"text": "✏️ تغییر مقصد", "callback_data": f"edit_destination:{args[0]}"},
            ]]}
            await self.client.send_message(chat_id, f"ویرایش مسیر {args[0]}:", keyboard)
            return
        if cmd in {"/pause", "/resume"}:
            if len(args) != 1:
                await self.client.send_message(chat_id, f"استفاده: {cmd} ROUTE_ID")
                return
            route = await self.db.get_route(args[0])
            if not route:
                await self.client.send_message(chat_id, "مسیر پیدا نشد.")
                return
            await self.db.set_route_enabled(args[0], cmd == "/resume")
            await self.client.send_message(chat_id, "وضعیت مسیر تغییر کرد.")
            await self._render_panel("routes")
            return
        if cmd in {"/pauseall", "/resumeall"}:
            routes = await self.db.list_routes()
            enabled = cmd == "/resumeall"
            for r in routes:
                await self.db.set_route_enabled(r["route_id"], enabled)
            await self.client.send_message(chat_id, f"وضعیت {len(routes)} مسیر تغییر کرد.")
            await self._render_panel("routes")
            return
        if cmd == "/delete":
            if len(args) != 1:
                await self.client.send_message(chat_id, "استفاده: /delete ROUTE_ID")
                return
            route = await self.db.get_route(args[0])
            if not route:
                await self.client.send_message(chat_id, "مسیر پیدا نشد.")
                return
            await self.db.save_control_session(uid, "delete_confirm", {"route_id": args[0]})
            await self.client.send_message(chat_id, f"برای بایگانی مسیر {args[0]} پاسخ بده: /confirm_delete {args[0]}\\nلغو: /cancel")
            return
        if cmd == "/confirm_delete":
            if len(args) != 1:
                await self.client.send_message(chat_id, "شناسه مسیر را وارد کن.")
                return
            session = await self.db.get_control_session(uid)
            if not session or session["stage"] != "delete_confirm" or session["payload"].get("route_id") != args[0]:
                await self.client.send_message(chat_id, "تأیید معتبر نیست؛ ابتدا /delete ID بزن.")
                return
            await self.db.archive_route(args[0])
            await self.db.clear_control_session(uid)
            await self.client.send_message(chat_id, "مسیر بایگانی شد.")
            await self._render_panel("routes")
            return
        if cmd == "/sources":
            text = format_report(await asyncio.to_thread(report, self.db._db))
            for start in range(0, len(text), 3900):
                await self.client.send_message(chat_id, text[start:start + 3900])
            return
        if cmd == "/status":
            routes = await self.db.list_routes()
            counts = await self.db.status_counts()
            await self.client.send_message(chat_id,
                f"📊 وضعیت رله\\nمسیرها: {len(routes)} | فعال: {sum(bool(r['enabled']) for r in routes)}\\n"
                f"صف: {counts.get('pending',0)} | پردازش: {counts.get('processing',0)} | ناموفق: {counts.get('failed',0)}"
                f" | آرشیو: {counts.get('parked',0)}")
            return
        if cmd == "/retry":
            if len(args) > 1:
                await self.client.send_message(chat_id, "استفاده: /retry یا /retry ROUTE_ID")
                return
            if args:
                route = await self.db.get_route(args[0])
                if not route:
                    await self.client.send_message(chat_id, "مسیر پیدا نشد.")
                    return
                count = await self.db.requeue_failed(
                    tenant_id=route["tenant_id"], source=route["source"]
                )
            else:
                count = await self.db.requeue_failed()
            await self.client.send_message(chat_id, f"♻️ {count} مورد ناموفق برای تلاش مجدد در صف قرار گرفت.")
            return
        if cmd == "/whoami":
            await self.client.send_message(chat_id, f"شناسه مدیر: {uid}")
            return
        if cmd == "/test":
            if len(args) != 1:
                await self.client.send_message(chat_id, "استفاده: /test ROUTE_ID")
                return
            route = await self.db.get_route(args[0])
            if not route:
                await self.client.send_message(chat_id, "مسیر پیدا نشد.")
                return
            try:
                _source, source_title = await self.source.validate_source(route["source"])
                runtime = self.runtimes.get(str(route["tenant_id"]))
                if runtime is None:
                    raise ValueError("تنظیمات Tenant پیدا نشد")
                result = await runtime.bale.get_chat(route["destination_chat_id"])
                info = result.get("result") or {}
                await runtime.bale.send_message(
                    route["destination_chat_id"],
                    f"🔎 پیام آزمایشی رله | مسیر {args[0]}\\nاین پیام برای بررسی مجوز ارسال بات است."
                )
                destination_title = (
                    info.get("title") or info.get("username")
                    or route["destination_chat_id"]
                )
                await self.client.send_message(
                    chat_id,
                    f"✅ بررسی مسیر {args[0]} موفق بود.\\n"
                    f"📥 تلگرام: {source_title}\\n"
                    f"📤 بله: {destination_title}\\n"
                    "✅ ارسال پیام آزمایشی هم موفق بود؛ پیام بالا در مقصد ثبت شده است."
                )
            except Exception as exc:
                await self.client.send_message(
                    chat_id,
                    f"❌ بررسی مسیر ناموفق بود: {redact(str(exc))[:220]}"
                )
            return
        if cmd == "/cancel":
            await self.db.clear_control_session(uid)
            await self.client.send_message(chat_id, "فرایند لغو شد.")
            return
        session = await self.db.get_control_session(uid)
        if not session:
            return
        stage, payload = session["stage"], session["payload"]
        if stage in {"source", "edit_source"}:
            try:
                source, title = await self.source.validate_source(text)
            except Exception as exc:
                await self.client.send_message(chat_id, f"❌ منبع تلگرام قابل تأیید نیست: {redact(str(exc))[:220]}\nدوباره بفرست یا /cancel")
                return
            if stage == "edit_source":
                await self.db.update_route(payload["route_id"], source=source)
                await self.db.clear_control_session(uid)
                await self.client.send_message(chat_id, f"✅ منبع مسیر تغییر کرد: {title}")
                await self._render_panel("routes")
                return
            payload.update({"source": source, "source_title": title})
            await self.db.save_control_session(uid, "destination", payload)
            await self.client.send_message(chat_id, f"✅ منبع تأیید شد: {title}\nحالا مقصد بله را بفرست (@username، لینک ble.ir یا شناسه عددی).")
            return
        if stage in {"destination", "edit_destination"}:
            try:
                destination = normalize_destination(text)
                tenant_id = payload.get("tenant_id")
                if stage == "edit_destination":
                    route = await self.db.get_route(payload["route_id"])
                    if not route:
                        raise ValueError("مسیر دیگر وجود ندارد")
                    tenant_id = route["tenant_id"]
                runtime = self.runtimes.get(str(tenant_id))
                if runtime is None:
                    raise ValueError("تنظیمات tenant پیدا نشد")
                body = await runtime.bale.get_chat(destination)
                info = body.get("result") or {}
                title = info.get("title") or info.get("username") or destination
            except Exception as exc:
                await self.client.send_message(chat_id, f"❌ مقصد قابل بررسی نیست: {redact(str(exc))[:220]}\nدوباره بفرست یا /cancel")
                return
            if stage == "edit_destination":
                await self.db.update_route(payload["route_id"], destination_chat_id=destination)
                await self.db.clear_control_session(uid)
                await self.client.send_message(chat_id, f"✅ مقصد مسیر تغییر کرد: {title}\nتوجه: getChat دسترسی مشاهده را بررسی می‌کند؛ مجوز ارسال باید جداگانه با تست مدیر تأیید شود.")
                await self._render_panel("routes")
                return
            payload.update({"destination": destination, "destination_title": str(title)})
            await self.db.save_control_session(uid, "confirm", payload)
            keyboard = {"inline_keyboard": [[
                {"text": "✅ تأیید و ساخت مسیر", "callback_data": "route_confirm"},
                {"text": "لغو", "callback_data": "route_cancel"},
            ]]}
            await self.client.send_message(
                chat_id,
                "پیش‌نمایش مسیر جدید\n\n"
                f"📥 تلگرام: {payload.get('source_title')} ({payload['source']})\n"
                f"📤 بله: {title} ({destination})\n"
                f"🏷 Tenant: {tenant_id}\n\n"
                "بررسی getChat موفق بود؛ این موضوع به‌تنهایی مجوز ارسال را تضمین نمی‌کند.",
                reply_markup=keyboard,
            )

    async def _private_chat(self, user_id: str) -> str | None:
        return await self.db.get_control_user_chat(user_id)

    async def _send_private(self, user_id: str, text: str,
                            reply_markup: dict[str, Any] | None = None) -> bool:
        chat_id = await self._private_chat(user_id)
        if not chat_id:
            return False
        await self.client.send_message(chat_id, text, reply_markup=reply_markup)
        return True

    async def _answer_callback_safely(
        self, callback_id: str, text: str | None = None,
        show_alert: bool = False
    ) -> None:
        try:
            await self.client.answer_callback_query(
                callback_id, text=text, show_alert=show_alert
            )
        except Exception as exc:
            logger.warning(
                "Callback acknowledgement failed; continuing action: %s",
                redact(str(exc))[:200],
            )

    async def _handle_callback(self, callback: dict[str, Any]) -> None:
        logging.info('CONTROL_DIAG: callback received data=%s', str(callback.get('data', ''))[:100])
        user = callback.get("from") or {}
        user_id = user.get("id")
        callback_id = callback.get("id")
        if not self._is_admin(user_id):
            if callback_id:
                await self._answer_callback_safely(
                    str(callback_id), "اجازه دسترسی ندارید.", show_alert=True
                )
            return
        uid = str(int(user_id))
        data = str(callback.get("data") or "")
        message = callback.get("message") or {}
        chat = message.get("chat") or {}
        is_private = chat.get("type") == "private"
        needs_private = data == "add" or data.startswith((
            "source:", "destination:", "edit_source:", "edit_destination:"
        ))
        if needs_private and not await self._private_chat(uid):
            if callback_id:
                await self._answer_callback_safely(
                    str(callback_id),
                    "ابتدا در گفت‌وگوی خصوصی بات /start را بزنید.",
                    show_alert=True,
                )
            return
        if not is_private:
            configured = str(self.settings.bale_control_chat_id)
            actual = str(chat.get("id"))
            username = str(chat.get("username") or "").lstrip("@")
            if configured not in {actual, username, "@" + username}:
                if callback_id:
                    await self._answer_callback_safely(
                        str(callback_id), "این دکمه مربوط به پنل مدیریت نیست.", show_alert=True
                    )
                return
            stored_id = await self.db.get_panel_message()
            if stored_id and str(message.get("message_id")) != stored_id:
                if callback_id:
                    await self._answer_callback_safely(
                        str(callback_id),
                        "این پنل قدیمی است؛ پنل جدید را با /panel باز کن.",
                        show_alert=True,
                    )
                return
        if callback_id:
            await self._answer_callback_safely(str(callback_id))
        if data == "home" or data == "refresh":
            await self._render_panel("home")
            return
        if data == "routes":
            await self._render_panel("routes")
            return
        if data == "add":
            private_chat = await self._private_chat(uid)
            if not private_chat:
                return
            if len(self.tenants) == 1:
                tenant_id = next(iter(self.tenants))
                await self.db.save_control_session(uid, "source", {"tenant_id": tenant_id})
                await self._send_private(uid, "آدرس یا شناسه کانال مبدأ تلگرام را بفرست. برای لغو /cancel")
            else:
                rows = [[{"text": tenant_id, "callback_data": f"tenant:{tenant_id}"}] for tenant_id in sorted(self.tenants)]
                await self.db.save_control_session(uid, "tenant", {})
                await self._send_private(uid, "این مسیر به کدام tenant تعلق دارد؟", {"inline_keyboard": rows})
            return
        if data.startswith("tenant:") and is_private:
            tenant_id = data.split(":", 1)[1]
            if tenant_id in self.tenants:
                await self.db.save_control_session(uid, "source", {"tenant_id": tenant_id})
                await self._send_private(uid, "آدرس یا شناسه کانال مبدأ تلگرام را بفرست. برای لغو /cancel")
            return
        if data == "route_cancel" and is_private:
            await self.db.clear_control_session(uid)
            await self._send_private(uid, "ساخت مسیر لغو شد.")
            return
        if data == "route_confirm" and is_private:
            session = await self.db.get_control_session(uid)
            if not session or session["stage"] != "confirm":
                await self._send_private(uid, "این درخواست منقضی شده است؛ دوباره مسیر را بساز.")
                return
            p = session["payload"]
            try:
                route = await self.db.add_route(p["tenant_id"], p["source"], p["destination"])
            except ValueError:
                existing = await self.db.list_routes()
                route = next((r for r in existing if r["tenant_id"] == p["tenant_id"] and r["source"] == p["source"]), None)
                if not route:
                    raise
            await self.db.clear_control_session(uid)
            await self._send_private(uid, f"✅ مسیر ثبت شد.\nشناسه: {route['route_id']}\nوضعیت: فعال")
            await self._render_panel("routes")
            return
        parts = data.split(":")
        if len(parts) == 3 and parts[0] == "set":
            route = await self.db.get_route(parts[1])
            if route:
                await self.db.set_route_enabled(parts[1], parts[2] == "1")
                await self._render_panel("routes")
            return
        if len(parts) == 2 and parts[0] == "archive":
            route = await self.db.get_route(parts[1])
            if not route:
                await self._send_private(uid, "مسیر پیدا نشد یا قبلاً بایگانی شده است.")
                return
            await self.db.save_control_session(
                uid, "delete_confirm", {"route_id": parts[1]}
            )
            await self._send_private(
                uid,
                f"برای بایگانی مسیر {parts[1]} این دستور را بفرست:\\n"
                f"/confirm_delete {parts[1]}\\nلغو: /cancel"
            )
            return
        if len(parts) == 2 and parts[0] in {
            "source", "destination", "edit_source", "edit_destination"
        }:
            route = await self.db.get_route(parts[1])
            if not route:
                return
            if not await self._private_chat(uid):
                return
            stage = "edit_source" if parts[0] in {"source", "edit_source"} else "edit_destination"
            await self.db.save_control_session(uid, stage, {"route_id": parts[1]})
            prompt = "منبع جدید تلگرام را بفرست." if stage == "edit_source" else "مقصد جدید بله را بفرست."
            await self._send_private(uid, prompt + " برای لغو /cancel")

    async def _render_panel(self, view: str) -> None:
        async with self._panel_lock:
            routes = await self.db.list_routes()
            active = sum(1 for route in routes if route["enabled"])
            paused = len(routes) - active
            counts = await self.db.status_counts()
            if view == "routes":
                lines = ["🧭 مدیریت مسیرهای رله", ""]
                keyboard_rows: list[list[dict[str, str]]] = []
                if not routes:
                    lines.append("هنوز مسیری ثبت نشده است.")
                for route in routes[:10]:
                    status = "🟢 فعال" if route["enabled"] else "⏸ متوقف"
                    lines.append(
                        f"{status} | {route['tenant_id']}\n"
                        f"📥 {route['source']}\n📤 {route['destination_chat_id']}"
                    )
                    wanted = "0" if route["enabled"] else "1"
                    label = "⏸ توقف" if route["enabled"] else "▶️ فعال‌سازی"
                    keyboard_rows.append([
                        {"text": label, "callback_data": f"set:{route['route_id']}:{wanted}"},
                        {"text": "✏️ مبدأ", "callback_data": f"source:{route['route_id']}"},
                        {"text": "✏️ مقصد", "callback_data": f"destination:{route['route_id']}"},
                        {"text": "🗄 بایگانی", "callback_data": f"archive:{route['route_id']}"},
                    ])
                keyboard_rows.append([{"text": "➕ افزودن مسیر", "callback_data": "add"}, {"text": "⬅️ خانه", "callback_data": "home"}])
                text = "\n\n".join(lines)
                markup = {"inline_keyboard": keyboard_rows}
            else:
                text = (
                    "🎛 مرکز کنترل رله تلگرام به بله\n\n"
                    "🟢 پنل مدیریت آماده است\n"
                    f"🔀 مسیرها: {len(routes)}\n"
                    f"✅ فعال: {active} | ⏸ متوقف: {paused}\n\n"
                    f"📥 صف: {counts.get('pending', 0)} | ⚙️ درحال پردازش: {counts.get('processing', 0)}\n"
                    f"❌ ناموفق: {counts.get('failed', 0)} | 🗄 آرشیو: {counts.get('parked', 0)}\n\n"
                    "برای مدیریت هر اتصال، «مدیریت مسیرها» را انتخاب کن."
                )
                markup = {"inline_keyboard": [
                    [{"text": "➕ افزودن مسیر", "callback_data": "add"}, {"text": "📋 مدیریت مسیرها", "callback_data": "routes"}],
                    [{"text": "🔄 به‌روزرسانی", "callback_data": "refresh"}],
                ]}
            message_id = await self.db.get_panel_message()
            if message_id:
                try:
                    await self.client.edit_message(
                        self.settings.bale_control_chat_id, message_id, text, reply_markup=markup
                    )
                    return
                except Exception as exc:
                    error_text = str(exc).lower()
                    if "message is not modified" in error_text or "message_not_modified" in error_text:
                        # Bale rejects no-op edits with 400; the existing panel is still valid.
                        logger.debug("control panel is already up to date")
                        return
                    logger.warning("could not edit control panel; recreating: %s", redact(str(exc))[:180])
            result = await self.client.send_message(
                self.settings.bale_control_chat_id, text, reply_markup=markup
            )
            new_id = extract_message_id(result)
            if new_id:
                await self.db.set_panel_message(new_id)


__all__ = ["BaleControlBot", "normalize_destination"]
