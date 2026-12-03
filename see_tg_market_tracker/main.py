import asyncio
import json
import logging
import os

import aiohttp
import websockets

# ================== НАСТРОЙКИ ==================
BOT_TOKEN = os.getenv("BOT_TOKEN")
SEE_API_KEY = os.getenv("SEE_API_KEY")
CHAT_ID = os.getenv("CHAT_ID")

WS_URL = f"wss://live.see.tg/v1/ws?token={SEE_API_KEY}"

# Какие события слушаем
SUBSCRIBE_EVENTS = ["listing", "price", "delisting", "sale"]

# ===============================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger("see-tg-tracker")


def format_price(price_data: dict) -> str:
    """Преобразует цену из API в читаемый вид"""
    if not price_data:
        return "—"

    amount = price_data.get("amount")
    currency = price_data.get("currency", "").lower()

    if amount is None:
        return "—"

    try:
        amount = float(amount)
    except (TypeError, ValueError):
        return str(amount)

    if currency in ("gram", "ton"):
        # nanotons → TON
        ton = amount / 1_000_000_000
        if ton >= 1:
            return f"{ton:.2f} TON"
        return f"{ton:.4f} TON"
    elif currency == "usdt":
        return f"{amount / 1_000_000:.2f} USDT"
    elif currency == "xtr":
        return f"{int(amount)} Stars"
    else:
        return f"{amount} {currency.upper()}"


def make_gift_link(gift: dict) -> str:
    """Делает ссылку на подарок"""
    slug = gift.get("slug")
    num = gift.get("num")
    if slug and num is not None:
        return f"https://t.me/nft/{slug}-{num}"
    return ""


def build_message(event_type: str, data: dict) -> str:
    gift = data.get("gift") or {}
    price = data.get("price") or {}
    market = data.get("market", "—")
    owner_name = gift.get("owner_name") or data.get("owner_name") or "—"

    title = gift.get("title") or gift.get("slug") or "Unknown"
    num = gift.get("num")
    full_name = f"{title} #{num}" if num is not None else title

    link = make_gift_link(gift)
    price_str = format_price(price)

    event_emoji = {
        "listing": "🟢 Новый листинг",
        "price": "🔄 Изменение цены",
        "delisting": "🔴 Снят с продажи",
        "sale": "💰 Продажа",
    }.get(event_type, event_type.upper())

    lines = [
        f"<b>{event_emoji}</b>",
        f"",
        f"<b>Подарок:</b> {full_name}",
    ]

    if link:
        lines.append(f"<b>Ссылка:</b> <a href='{link}'>{link}</a>")

    lines.append(f"<b>Цена:</b> {price_str}")
    lines.append(f"<b>Маркет:</b> {market}")
    lines.append(f"<b>Владелец:</b> {owner_name}")

    return "\n".join(lines)


async def send_telegram(text: str):
    """Отправка сообщения в Telegram"""
    if not BOT_TOKEN or not CHAT_ID:
        logger.error("BOT_TOKEN или CHAT_ID не заданы")
        return

    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
    payload = {
        "chat_id": CHAT_ID,
        "text": text,
        "parse_mode": "HTML",
        "disable_web_page_preview": False,
    }

    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(url, json=payload, timeout=15) as resp:
                if resp.status != 200:
                    body = await resp.text()
                    logger.error(f"Telegram error {resp.status}: {body}")
    except Exception as e:
        logger.error(f"Ошибка отправки в Telegram: {e}")


async def handle_event(msg: dict):
    """Обработка одного события"""
    if msg.get("type") != "event":
        return

    event_type = msg.get("event")
    if event_type not in ("listing", "price", "delisting", "sale"):
        return

    try:
        text = build_message(event_type, msg)
        await send_telegram(text)
        logger.info(f"Отправлено: {event_type} | {msg.get('gift', {}).get('title')}")
    except Exception as e:
        logger.exception(f"Ошибка обработки события: {e}")


async def run_websocket():
    """Основной цикл WebSocket с авто-переподключением"""
    while True:
        try:
            logger.info("Подключаюсь к see.tg WebSocket...")
            async with websockets.connect(
                WS_URL,
                ping_interval=20,
                ping_timeout=20,
                close_timeout=5,
                max_size=10_000_000,
            ) as ws:
                # Подписываемся
                subscribe = {
                    "type": "subscribe",
                    "events": SUBSCRIBE_EVENTS,
                }
                await ws.send(json.dumps(subscribe))
                logger.info(f"Подписка отправлена: {SUBSCRIBE_EVENTS}")

                # Сообщение о старте
                await send_telegram(
                    "✅ <b>See.tg Market Tracker запущен</b>\n"
                    f"Слушаю события: {', '.join(SUBSCRIBE_EVENTS)}"
                )

                async for raw in ws:
                    try:
                        msg = json.loads(raw)
                        await handle_event(msg)
                    except json.JSONDecodeError:
                        logger.warning(f"Не JSON: {raw[:200]}")
                    except Exception as e:
                        logger.exception(f"Ошибка в цикле: {e}")

        except websockets.exceptions.ConnectionClosed as e:
            logger.warning(f"Соединение закрыто: {e}. Переподключение через 5 сек...")
        except Exception as e:
            logger.exception(f"Ошибка WebSocket: {e}. Переподключение через 5 сек...")

        await asyncio.sleep(5)


async def main():
    if not all([BOT_TOKEN, SEE_API_KEY, CHAT_ID]):
        logger.error("Не заданы обязательные переменные: BOT_TOKEN, SEE_API_KEY, CHAT_ID")
        return

    logger.info("Трекер запущен")
    await run_websocket()


if __name__ == "__main__":
    asyncio.run(main())
