"""
TON Payment Verification Backend
Автоверификация платежей через TON блокчейн для AIGrowthFlow
"""
from __future__ import annotations

import asyncio
import hashlib
import logging
import os
import time
from typing import Optional

import httpx
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="AGC TON Payment API", version="1.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # в проде заменить на ["https://aigrowthflow-portfolio.pages.dev"]
    allow_methods=["GET", "POST"],
    allow_headers=["*"],
)

# ── Конфиг ───────────────────────────────────────────────────────────────────
TON_WALLET   = os.getenv("TON_WALLET",   "UQBIY2aWqZdv8kxGvhmKvnLFoiGREtQ6fN0Z53bFW69hQ8E6")
TON_API_KEY  = os.getenv("TON_API_KEY",  "")          # https://t.me/tonapibot → /gettoken
BOT_TOKEN    = os.getenv("BOT_TOKEN",    "")          # https://t.me/BotFather → /newbot
ADMIN_CHAT   = os.getenv("ADMIN_CHAT",   "")          # ваш Telegram chat_id
TON_RATE_RUB = float(os.getenv("TON_RATE_RUB", "78"))
TONCENTER    = "https://toncenter.com/api/v2"

# ── In-memory хранилище заказов (в проде заменить на Redis) ──────────────────
# {order_id: {amount_nano, product, email, verified, ts, notified}}
_orders: dict[str, dict] = {}

# Уже обработанные транзакции (чтобы не засчитывать дважды)
_seen_tx: set[str] = set()


# ── Схемы ────────────────────────────────────────────────────────────────────
class CreateOrderRequest(BaseModel):
    order_id: str
    amount_rub: float
    product: str
    email: Optional[str] = ""


class OrderStatus(BaseModel):
    status: str           # pending | paid | expired | not_found
    order_id: str
    product: Optional[str] = None
    amount_ton: Optional[float] = None


# ── Хелперы ──────────────────────────────────────────────────────────────────
def rub_to_nano(rub: float) -> int:
    """Рубли → нано-TON (с комиссией сети +0.05 TON)."""
    ton = rub / TON_RATE_RUB + 0.05
    return int(ton * 1_000_000_000)


def nano_to_ton(nano: int) -> float:
    return nano / 1_000_000_000


def _tx_hash(tx: dict) -> str:
    """Уникальный идентификатор транзакции."""
    lt  = tx.get("transaction_id", {}).get("lt", "")
    hsh = tx.get("transaction_id", {}).get("hash", "")
    return f"{lt}:{hsh}"


async def _send_tg(text: str) -> None:
    """Отправить сообщение администратору в Telegram."""
    if not BOT_TOKEN or not ADMIN_CHAT:
        logger.warning("BOT_TOKEN или ADMIN_CHAT не заданы — уведомление пропущено")
        return
    async with httpx.AsyncClient(timeout=10) as client:
        try:
            await client.post(
                f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
                json={"chat_id": ADMIN_CHAT, "text": text, "parse_mode": "HTML"},
            )
        except Exception as exc:
            logger.warning("Telegram уведомление не отправлено: %s", exc)


# ── API эндпоинты ─────────────────────────────────────────────────────────────
@app.get("/")
async def health():
    return {"ok": True, "wallet": TON_WALLET[:10] + "…"}


@app.post("/ton/create_order", response_model=OrderStatus)
async def create_order(req: CreateOrderRequest):
    """Фронт вызывает перед показом TON-кнопки."""
    if req.amount_rub < 0:
        raise HTTPException(400, "Сумма не может быть отрицательной")

    amount_nano = rub_to_nano(req.amount_rub)
    _orders[req.order_id] = {
        "amount_nano": amount_nano,
        "amount_rub":  req.amount_rub,
        "product":     req.product,
        "email":       req.email or "",
        "verified":    False,
        "notified":    False,
        "ts":          time.time(),
    }
    logger.info("Создан заказ %s: %s ₽ → %s nanoTON", req.order_id, req.amount_rub, amount_nano)
    return OrderStatus(
        status="pending",
        order_id=req.order_id,
        product=req.product,
        amount_ton=nano_to_ton(amount_nano),
    )


@app.get("/ton/check/{order_id}", response_model=OrderStatus)
async def check_order(order_id: str):
    """Фронт вызывает каждые 5 сек для polling."""
    order = _orders.get(order_id)
    if not order:
        return OrderStatus(status="not_found", order_id=order_id)

    # Истёк (10 минут)
    if time.time() - order["ts"] > 600:
        return OrderStatus(status="expired", order_id=order_id)

    if order["verified"]:
        return OrderStatus(
            status="paid",
            order_id=order_id,
            product=order["product"],
            amount_ton=nano_to_ton(order["amount_nano"]),
        )

    return OrderStatus(status="pending", order_id=order_id, product=order["product"])


@app.get("/ton/verify")
async def verify_transactions():
    """
    Смотрит последние входящие транзакции на кошелёк.
    Вызывать по cron каждые 15–30 сек (Railway Cron / внешний cron).
    """
    params: dict = {"address": TON_WALLET, "limit": 20}
    if TON_API_KEY:
        params["api_key"] = TON_API_KEY

    async with httpx.AsyncClient(timeout=15) as client:
        try:
            r = await client.get(f"{TONCENTER}/getTransactions", params=params)
            r.raise_for_status()
        except Exception as exc:
            logger.error("TON API ошибка: %s", exc)
            return {"ok": False, "error": str(exc)}

    txs = r.json().get("result", [])
    matched = []

    for tx in txs:
        tx_id = _tx_hash(tx)
        if tx_id in _seen_tx:
            continue

        in_msg = tx.get("in_msg", {})
        comment = in_msg.get("message", "").strip()   # orderId из комментария
        amount  = int(in_msg.get("value", 0))         # нано-TON

        order = _orders.get(comment)
        if not order or order["verified"]:
            continue

        # Допуск ±3% (курс мог немного измениться)
        expected = order["amount_nano"]
        if amount >= expected * 0.97:
            order["verified"] = True
            _seen_tx.add(tx_id)
            matched.append(comment)
            logger.info("✅ Оплата подтверждена: %s, %.4f TON", comment, nano_to_ton(amount))
            await _notify(comment, order, nano_to_ton(amount))

    return {"ok": True, "checked": len(txs), "matched": matched}


async def _notify(order_id: str, order: dict, paid_ton: float) -> None:
    if order.get("notified"):
        return
    order["notified"] = True

    text = (
        f"✅ <b>Оплата TON подтверждена</b>\n\n"
        f"📦 Продукт: {order['product']}\n"
        f"💰 Сумма: {order['amount_rub']} ₽ / {paid_ton:.4f} TON\n"
        f"📧 Email: {order['email'] or '—'}\n"
        f"🔑 Order ID: <code>{order_id}</code>\n\n"
        f"→ Выдать доступ клиенту!"
    )
    await _send_tg(text)


# ── Фоновый polling (альтернатива cron) ──────────────────────────────────────
@app.on_event("startup")
async def _start_background_verifier():
    """Запускает фоновую задачу проверки транзакций каждые 20 сек."""
    async def _loop():
        await asyncio.sleep(5)  # дать серверу стартовать
        while True:
            try:
                await verify_transactions()
            except Exception as exc:
                logger.error("Verifier error: %s", exc)
            await asyncio.sleep(20)

    asyncio.create_task(_loop())
