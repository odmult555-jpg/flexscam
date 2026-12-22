"""Локальный помощник: печатает строку сессии для переменной TG_SESSION.
Запускать на своём компьютере, не на хосте:  python make_session.py
Конвертация готового файла:  python make_session.py --from-file session.session
Результат = полный доступ к аккаунту. Не коммитьте и не показывайте."""
import os, sys, asyncio
from telethon import TelegramClient
from telethon.sessions import StringSession

def ask(name, env):
    return os.getenv(env) or input(f"{name}: ").strip()

async def main():
    api_id = int(ask("api_id", "API_ID")); api_hash = ask("api_hash", "API_HASH")
    if "--from-file" in sys.argv:
        path = sys.argv[sys.argv.index("--from-file") + 1].removesuffix(".session")
        src = TelegramClient(path, api_id, api_hash)
        await src.connect()
        if not await src.is_user_authorized():
            sys.exit("Сессия не авторизована")
        print("\nTG_SESSION=" + StringSession.save(src.session)); await src.disconnect(); return
    async with TelegramClient(StringSession(), api_id, api_hash) as c:
        await c.start(phone=lambda: input("Телефон (+7...): ").strip())
        print("\nTG_SESSION=" + c.session.save())

asyncio.run(main())
