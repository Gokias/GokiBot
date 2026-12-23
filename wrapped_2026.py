"""One-off 2026 Wrapped jobs. Keep the private release manifest outside the repo."""
import argparse
import asyncio
import base64
from collections import Counter
from contextlib import closing
from datetime import date, datetime, timedelta
import itertools
import json
import os
from pathlib import Path
import re
import sqlite3
import urllib.request
from zoneinfo import ZoneInfo

PT = ZoneInfo("America/Los_Angeles")
END = date(2026, 12, 31)
DELIVERY = datetime(2027, 1, 1, 9, tzinfo=PT)
HOME = Path.home() / ".local/share/poopbot-wrapped-2026"
ROOT = Path(__file__).resolve().parent
HOST = "https://wrapped.hedgle.app"


def summarize(rows, through):
    """Return counts and calendar offsets only. No notes or individual timestamps."""
    logs, timed, extra = [], [], Counter()
    for stamp, note in rows:
        t = datetime.fromisoformat(stamp).astimezone(PT)
        if t.year != END.year or t.date() > through:
            continue
        explicit = (note or "").startswith("backdated_from_message:")
        if logs and not explicit and 0 <= t.timestamp() - logs[-1].timestamp() <= 300:
            extra[t.date()] += 1
        else:
            timed.append(t)
        logs.append(t)
    if not logs:
        raise ValueError("No eligible logs")
    days = Counter(t.date() for t in timed)
    dates = sorted(days)
    first = dates[0]
    span = (through - first).days + 1
    runs = [list(group) for _, group in itertools.groupby(
        enumerate(dates), lambda pair: pair[1].toordinal() - pair[0])]
    streak = max(runs, key=len)
    gaps = credit = 0
    for a, b in zip(dates, dates[1:] + [through + timedelta(days=1)]):
        gap = (b - a).days - 1
        if gap >= 4:
            gaps += gap
            credit += extra[b]
    missed = max(0, round(len(timed) * gaps / (span - gaps)) - credit)
    months = Counter(t.month for t in logs)
    best, count = days.most_common(1)[0]
    return dict(
        span=span, months=[months[i] for i in range(1, 13)],
        days=len({t.date() for t in logs}), repeats=sum(n > 1 for n in days.values()),
        streak=[streak[0][1].timetuple().tm_yday, len(streak)],
        best=[best.timetuple().tm_yday, count, sum(n == count for n in days.values())],
        weekday=Counter(t.weekday() for t in timed).most_common(1)[0],
        hour=Counter(t.hour for t in timed).most_common(1)[0],
        gaps=gaps, extras=extra.total(), credit=credit, missed=missed,
    )


def events(db, uid):
    return db.execute("""
        SELECT e.timestamp_local, e.note FROM events e
        WHERE e.event_type='POOP' AND e.user_id=?
        AND NOT EXISTS (SELECT 1 FROM events u WHERE u.event_type='UNDO'
          AND u.user_id=e.user_id AND u.target_event_id=e.event_id)
        ORDER BY e.timestamp_utc, e.event_id
    """, (uid,))


def encode_link(person, stats):
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM

    key = person["key"]
    aes = AESGCM(base64.urlsafe_b64decode(key + "="))
    nonce = os.urandom(12)
    data = json.dumps(stats, separators=(",", ":")).encode()
    sealed = nonce + aes.encrypt(nonce, data, b"wrapped-2026")
    suffix = base64.urlsafe_b64encode(sealed).decode().rstrip("=")
    link = f"{HOST}{person['path']}#{key}.{suffix}"
    if len(link) > 512:
        raise ValueError("Link too long for Discord")
    return link


def write_state(file, obj):
    tmp = file.with_suffix(".tmp")
    tmp.write_text(json.dumps(obj))
    tmp.replace(file)


def generate(people, now, preview=False):
    if not preview and not (datetime(2026, 12, 31, 23, 59, tzinfo=PT) <= now < DELIVERY + timedelta(days=1)):
        raise RuntimeError("Outside generation window")
    batch = {}
    with closing(sqlite3.connect(f"file:{ROOT}/db/poopbot_2026.db?mode=ro", uri=True)) as db:
        db.execute("BEGIN")
        for person in people:
            uid = person["uid"]
            stats = summarize(events(db, uid), END)
            batch[str(uid)] = encode_link(person, stats)
    file = HOME / ("test.json" if preview else "batch.json")
    write_state(file, {"complete": now.date() > END, "links": batch})
    print("Generated", len(batch), "private links")


def check_batch(people, batch):
    links = batch["links"]
    if set(links) != {str(p["uid"]) for p in people}:
        raise ValueError("Unexpected recipients")
    for p in people:
        prefix = f"{HOST}{p['path']}#{p['key']}."
        link = links[str(p["uid"])]
        if not link.startswith(prefix) or len(link) > 512:
            raise ValueError("Wrong recap assigned")
        request = urllib.request.Request(HOST + p["path"], headers={"User-Agent": "PoopBot-Wrapped/2026"})
        with urllib.request.urlopen(request, timeout=15) as r:
            if r.status != 200 or b"wrapped-2026" not in r.read():
                raise RuntimeError("Release not available")


async def deliver_one(dm, bot_id, uid, url, discord):
    if dm.recipient.id != uid:
        raise RuntimeError("Unexpected DM participant")
    receipt = HOME / f"sent-{uid}.json"
    if receipt.exists():
        return
    # Recover a previously accepted send if the process died before writing its receipt.
    async for msg in dm.history(limit=None, after=DELIVERY - timedelta(minutes=1)):
        if msg.author.id == bot_id and any(
                getattr(b, "url", None) == url for row in msg.components for b in row.children):
            write_state(receipt, msg.id)
            return
    view = discord.ui.View(timeout=None)
    view.add_item(discord.ui.Button(label="Open my 2026 recap", url=url, style=discord.ButtonStyle.link))
    msg = await dm.send(
        "**Your PoopBot Wrapped 2026 is here!**\nTake a look back at your year on the can. "
        "The last slide is yours to save. Anyone with this link can open your recap.",
        view=view, allowed_mentions=discord.AllowedMentions.none())
    write_state(receipt, msg.id)


async def deliver(people, now, dry_run):
    import discord
    from dotenv import dotenv_values

    if not dry_run and not DELIVERY <= now < DELIVERY + timedelta(hours=15):
        raise RuntimeError("Outside delivery window")
    batch = json.loads((HOME / ("test.json" if dry_run else "batch.json")).read_text())
    if not dry_run and not batch["complete"]:
        raise RuntimeError("Waiting for end-of-year snapshot")
    check_batch(people, batch)
    failed = 0
    async with discord.Client(intents=discord.Intents.none()) as bot:
        await bot.login(dotenv_values(ROOT / ".env")["DISCORD_TOKEN"])
        if not bot.user.bot or bot.user.name != "PoopBot":
            raise RuntimeError("Unexpected bot")
        for person in people:
            try:
                uid = person["uid"]
                user = await bot.fetch_user(uid)
                if user.bot or user.id != uid or user.name.lower() != person["username"]:
                    raise RuntimeError("Recipient mismatch")
                if not dry_run:
                    dm = await user.create_dm()
                    await deliver_one(dm, bot.user.id, uid, batch["links"][str(uid)], discord)
            except Exception as error:
                failed += 1
                print("Recipient check or delivery failed", type(error).__name__)
    if failed:
        raise RuntimeError(f"{failed} failures")
    print("Verified recipients without sending" if dry_run else "Delivery complete")


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser()
    parser.add_argument("job", choices=["generate", "preview", "deliver", "check"])
    job = parser.parse_args().job
    people = json.loads((HOME / "release.json").read_text())
    if len(people) != 3 or any(len({p[k] for p in people}) != 3
                              for k in ("uid", "username", "path", "key")):
        raise ValueError("Expected three distinct recipients")
    if not all(re.fullmatch(r"/r/[\w-]{24}", p["path"]) and
               re.fullmatch(r"[\w-]{43}", p["key"]) for p in people):
        raise ValueError("Invalid release manifest")
    now = datetime.now(PT)
    if job in ("generate", "preview"):
        generate(people, now, job == "preview")
    else:
        asyncio.run(deliver(people, now, job == "check"))


if __name__ == "__main__":
    main()
