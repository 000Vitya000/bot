# blast_telethon.py
import asyncio
import csv
import json
import random
from datetime import datetime, UTC
from pathlib import Path
from typing import List, Optional, Tuple

from telethon import TelegramClient
from telethon.errors import (
    RPCError,
    SlowModeWaitError,
    FloodWaitError,
    ChatWriteForbiddenError,
    UsernameInvalidError,
    UsernameNotOccupiedError,
    UserDeactivatedBanError,
    UserPrivacyRestrictedError,
    PeerFloodError,
)

CONFIG_FILE = "config_telethon.json"
LOG_FILE = "blast_telethon_log.csv"


# -------------------- helpers --------------------
def load_cfg(path: str) -> dict:
    p = Path(path)
    if not p.exists():
        raise FileNotFoundError(f"Не найден {path}")
    with p.open("r", encoding="utf-8") as f:
        cfg = json.load(f)

    required = ["api_id", "api_hash", "session_name", "groups", "texts"]
    missing = [k for k in required if k not in cfg]
    if missing:
        raise ValueError(f"В {path} отсутствуют поля: {', '.join(missing)}")

    # дефолты
    cfg.setdefault("pause_between_groups_sec", 30)   # <-- новая настройка
    cfg.setdefault("round_pause_min_sec", 0)
    cfg.setdefault("round_pause_max_sec", 0)
    cfg.setdefault("jitter_min", 30)
    cfg.setdefault("jitter_max", 60)
    cfg.setdefault("max_retries", 3)
    return cfg


def utc_now_str() -> str:
    return datetime.now(UTC).isoformat()


def init_log(path: str) -> None:
    new = not Path(path).exists()
    with open(path, "a", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        if new:
            w.writerow(["ts_utc", "peer", "status", "message_id", "text_idx", "error"])


async def log_result(peer: str, status: str, message_id: Optional[int], text_idx: Optional[int], err: Optional[str]) -> None:
    with open(LOG_FILE, "a", encoding="utf-8", newline="") as f:
        csv.writer(f).writerow([utc_now_str(), peer, status, message_id or "", text_idx if text_idx is not None else "", err or ""])


def pick_text(texts: List[str], idx: int) -> Tuple[str, int]:
    if not texts:
        raise RuntimeError("Список текстов пуст (texts).")
    j = idx % len(texts)
    return texts[j], j


def jitter(a: int, b: int) -> int:
    if b < a:
        a, b = b, a
    return random.randint(a, b)


# -------------------- core send --------------------
async def send_once(
    client: TelegramClient,
    peer_raw: str,
    text: str,
    text_idx: int,
    jmin: int,
    jmax: int,
    max_retries: int = 3,
) -> Tuple[str, Optional[int], Optional[str]]:
    """
    Возвращает (status, message_id, error_text).
    Статусы: ok, slow_wait, flood_wait, forbidden, privacy, peer_flood, banned, invalid_username, error
    """
    tries = 0
    last_err = None

    while tries <= max_retries:
        try:
            entity = await client.get_entity(peer_raw)
            msg = await client.send_message(entity, text, silent=True)
            return "ok", (msg.id if msg else None), None

        except SlowModeWaitError as e:
            tries += 1
            wait_s = int(getattr(e, "seconds", 0)) + jitter(jmin, jmax)
            last_err = f"SlowModeWaitError: wait {wait_s}s"
            print(f"• {peer_raw}: slow mode → ждём {wait_s} сек.")
            await asyncio.sleep(wait_s)

        except FloodWaitError as e:
            tries += 1
            wait_s = int(getattr(e, "seconds", 0)) + jitter(jmin, jmax)
            last_err = f"FloodWaitError: wait {wait_s}s"
            print(f"• {peer_raw}: flood wait → ждём {wait_s} сек.")
            await asyncio.sleep(wait_s)

        except ChatWriteForbiddenError as e:
            return "forbidden", None, str(e)

        except UserPrivacyRestrictedError as e:
            return "privacy", None, str(e)

        except PeerFloodError as e:
            return "peer_flood", None, str(e)

        except UserDeactivatedBanError as e:
            return "banned", None, str(e)

        except (UsernameInvalidError, UsernameNotOccupiedError) as e:
            return "invalid_username", None, str(e)

        except asyncio.CancelledError:
            raise

        except RPCError as e:
            tries += 1
            last_err = f"RPCError: {e.__class__.__name__}: {e}"
            await asyncio.sleep(1 + jitter(jmin, jmax))

        except Exception as e:
            tries += 1
            last_err = f"Unexpected: {e.__class__.__name__}: {e}"
            await asyncio.sleep(1 + jitter(jmin, jmax))

    if last_err and "SlowModeWaitError" in last_err:
        return "slow_wait", None, last_err
    if last_err and "FloodWaitError" in last_err:
        return "flood_wait", None, last_err
    return "error", None, last_err or "unknown_error"


# -------------------- sequential round --------------------
async def blast_round_with_delays(
    client: TelegramClient,
    peers: List[str],
    texts: List[str],
    pause_between_groups: int,
    jmin: int,
    jmax: int,
    max_retries: int,
) -> None:
    for i, peer in enumerate(peers):
        text, t_idx = pick_text(texts, i)
        status, msg_id, err = await send_once(
            client, peer, text, t_idx, jmin, jmax, max_retries=max_retries
        )
        await log_result(peer, status, msg_id, t_idx, err)
        print(f"[{status:<12}] {peer}  msg_id={msg_id or '-'}  text_idx={t_idx}  {('— ' + err) if err else ''}")

        # пауза только если это не последняя группа в списке
        if i < len(peers) - 1 and pause_between_groups > 0:
            print(f"Пауза {pause_between_groups} сек. перед следующей группой...")
            try:
                await asyncio.sleep(pause_between_groups)
            except asyncio.CancelledError:
                raise


# -------------------- entrypoint --------------------
async def main():
    cfg = load_cfg(CONFIG_FILE)

    api_id = int(cfg["api_id"])
    api_hash = str(cfg["api_hash"])
    session_name = str(cfg["session_name"])
    peers = cfg.get("groups", [])           # берём как есть (можно дубли)
    texts = cfg.get("texts", [])

    pause_between_groups = int(cfg.get("pause_between_groups_sec", 30))
    pause_min = int(cfg.get("round_pause_min_sec", 0))
    pause_max = int(cfg.get("round_pause_max_sec", 0))
    jmin = int(cfg.get("jitter_min", 30))
    jmax = int(cfg.get("jitter_max", 60))
    max_retries = int(cfg.get("max_retries", 3))

    if not peers:
        print("⚠️  В config_telethon.json пустой список 'groups'.")
        return
    if not texts:
        print("⚠️  В config_telethon.json пустой список 'texts'.")
        return

    init_log(LOG_FILE)

    async with TelegramClient(session_name, api_id, api_hash) as client:
        me = await client.get_me()
        who = (f"@{me.username}" if getattr(me, 'username', None) else me.first_name) if me else "?"
        print(f"Logged in as: {who}")

        while True:
            # один проход по всем группам с паузами между ними
            await blast_round_with_delays(
                client,
                peers,
                texts,
                pause_between_groups=pause_between_groups,
                jmin=jmin,
                jmax=jmax,
                max_retries=max_retries,
            )

            # пауза между раундами
            if pause_max <= 0:
                break
            wait_s = random.randint(max(0, pause_min), max(pause_min, pause_max))
            wake_at = datetime.now(UTC).timestamp() + wait_s
            print(f"Пауза между раундами: {wait_s} сек.")
            try:
                await asyncio.sleep(wait_s)
            except asyncio.CancelledError:
                break


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n🛑 Прервано пользователем.")
