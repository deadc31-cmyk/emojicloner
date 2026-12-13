#!/usr/bin/env python3
# language: Python 3.11+, file: main.py, target: Discord selfbot
# requires: pip install -U discord.py-self aiohttp
#
# env vars to set on Railway:
#   DISCORD_TOKEN      your user token (required)
#   SOURCE_GUILD_ID    default source
#   TARGET_GUILD_ID    default target
#   AUTO_RESUME        "true" to resume running clone on restart (default: true)
#   CMS_PORT           falls back to PORT, then 8080
#   CMS_TOKEN          optional, if set requires ?token=xxx on web access
#   STATE_FILE         state.json default (set to /data/state.json if using volume)
#
# commands:
#   !clone                  run with defaults
#   !clone <src> <tgt>      explicit guild ids
#   !clone --dry            preview only
#   !clone --quiet          don't post progress to channel
#   !clone --no-probe       skip startup rate limit probe
#   !stop                   halt current run
#   !status                 progress summary
#   !ratelimit              bucket state + last 429
#   !cap                    show target cap and usage
#   !emojis [guild_id]      quick emoji count
#   !reset-cooldown         force-clear cooldown

import asyncio
import json
import os
import random
import sys
import time
from pathlib import Path
from typing import Optional

# --- FORCE THE CORRECT LIBRARY ---
try:
    import discord
    from discord.ext import commands
    import aiohttp
    from aiohttp import web
    
    # Check if the library is broken
    if not hasattr(discord, "Intents"):
        raise ImportError("discord module is missing Intents (likely wrong package installed).")
except ImportError as e:
    print("\n[!] FATAL ERROR: discord.py-self is not installed correctly.")
    print(f"[!] Details: {e}")
    print("[!] Make sure requirements.txt contains exactly: discord.py-self>=2.0.0")
    sys.exit(1)
# ----------------------------------

TOKEN = os.environ.get("DISCORD_TOKEN", "").strip()
DEFAULT_SOURCE = int(os.environ.get("SOURCE_GUILD_ID", "0") or 0)
DEFAULT_TARGET = int(os.environ.get("TARGET_GUILD_ID", "0") or 0)
AUTO_RESUME = os.environ.get("AUTO_RESUME", "true").lower() in ("1", "true", "yes")
CMS_PORT = int(os.environ.get("CMS_PORT") or os.environ.get("PORT") or "8080")
CMS_TOKEN = os.environ.get("CMS_TOKEN", "").strip()
STATE_FILE = Path(os.environ.get("STATE_FILE", "state.json"))

PACING_RANGE = (1.5, 3.0)
RATE_LIMIT_BUFFER = 60
TIER_LIMITS = {0: 50, 1: 100, 2: 150, 3: 250}

intents = discord.Intents.default()
intents.message_content = True
bot = commands.Bot(command_prefix="!", self_bot=True, intents=intents)

# ---------- runtime state ----------

_running = False
_stop_flag = False
_progress = {
    "status": "idle",
    "source_id": None,
    "target_id": None,
    "source_name": "",
    "target_name": "",
    "total": 0,
    "added": 0,
    "skipped": 0,
    "failed": 0,
    "started_at": None,
    "rate_limited_until": 0.0,
    "last_rate_limit_wait": 0.0,
    "rate_limit_hits": 0,
    "bucket": {},
    "last_added": "",
    "last_error": "",
}
_state_lock = asyncio.Lock()


def _now() -> float:
    return time.time()


def save_state():
    """atomic write — no half-broken json on restart."""
    tmp = STATE_FILE.with_suffix(".tmp")
    try:
        tmp.write_text(json.dumps(_progress, indent=2))
        tmp.replace(STATE_FILE)
    except Exception as e:
        print(f"[!] state save failed: {e}", flush=True)


def load_state():
    if not STATE_FILE.exists():
        return
    try:
        data = json.loads(STATE_FILE.read_text())
        if isinstance(data, dict):
            _progress.update(data)
    except Exception as e:
        print(f"[!] state load failed: {e}", flush=True)


def _cap(guild) -> int:
    cap = getattr(guild, "emoji_limit", None)
    if cap:
        return cap
    return TIER_LIMITS.get(guild.premium_tier, 50)


def _retry_after(exc) -> float:
    try:
        headers = exc.response.headers if exc.response is not None else {}
    except Exception:
        headers = {}
    for key in ("X-RateLimit-Reset-After", "Retry-After"):
        v = headers.get(key)
        if v is not None:
            try:
                return float(v)
            except (TypeError, ValueError):
                continue
    return 3600.0


def _capture_bucket(r):
    """stash rate-limit headers from any response so dashboard shows bucket drain."""
    try:
        h = r.headers
    except Exception:
        return
    bucket = {}
    for k, kk in (
        ("X-RateLimit-Limit", "limit"),
        ("X-RateLimit-Remaining", "remaining"),
        ("X-RateLimit-Reset-After", "reset_after"),
        ("X-RateLimit-Bucket", "bucket"),
    ):
        v = h.get(k)
        if v is not None:
            bucket[kk] = v
    if bucket:
        bucket["sampled_at"] = _now()
        _progress["bucket"] = bucket


# ---------- state-aware wait ----------

async def wait_for_cooldown():
    """if state has a future rate_limited_until, sleep until then."""
    until = _progress.get("rate_limited_until", 0.0)
    if until and until > _now():
        wait = until - _now()
        print(f"[*] resuming after persisted cooldown: {wait:.0f}s "
              f"(~{wait/3600:.1f}h)", flush=True)
        _progress["status"] = f"cooldown {wait:.0f}s"
        save_state()
        while until > _now() and not _stop_flag:
            await asyncio.sleep(min(30, until - _now()))
        _progress["rate_limited_until"] = 0.0
        _progress["status"] = "idle"


# ---------- emoji IO ----------

async def fetch_emoji_bytes(emoji) -> Optional[bytes]:
    ext = "gif" if emoji.animated else "png"
    url = f"https://cdn.discordapp.com/emojis/{emoji.id}.{ext}"
    try:
        async with aiohttp.ClientSession() as sess:
            async with sess.get(url, timeout=aiohttp.ClientTimeout(total=20)) as r:
                if r.status != 200:
                    return None
                return await r.read()
    except (aiohttp.ClientError, asyncio.TimeoutError):
        return None


async def try_add(target, emoji):
    """returns (kind, extra). kind in ok|invalid|forbidden|fetch_failed|rate_limited|error"""
    image = await fetch_emoji_bytes(emoji)
    if image is None:
        return ("fetch_failed", None)
    try:
        await target.create_custom_emoji(name=emoji.name, image=image)
        return ("ok", None)
    except discord.HTTPException as e:
        if e.response is not None:
            _capture_bucket(e.response)
        if e.status == 429:
            return ("rate_limited", _retry_after(e))
        if e.status == 400:
            return ("invalid", str(e)[:80])
        if e.status == 403:
            return ("forbidden", str(e)[:80])
        return ("error", f"{e.status} {str(e)[:80]}")
    except Exception as e:
        return ("error", str(e)[:80])


async def probe_rate_limit(target) -> bool:
    """try one throwaway emoji. True = available, False = rate limited (and waited)."""
    name = f"probe_{int(time.time())}"
    png_1x1 = bytes.fromhex(
        "89504E470D0A1A0A0000000D4948445200000001000000010806000000"
        "1F15C4890000000D49444154789C6300010000000500010D0A2DB400"
        "00000049454E44AE426082"
    )
    while True:
        try:
            e = await target.create_custom_emoji(name=name, image=png_1x1)
            try:
                await e.delete()
            except Exception:
                pass
            return True
        except discord.HTTPException as ex:
            if ex.status == 429:
                wait = _retry_after(ex) + RATE_LIMIT_BUFFER
                _progress["rate_limited_until"] = _now() + wait
                _progress["last_rate_limit_wait"] = wait
                _progress["rate_limit_hits"] += 1
                save_state()
                print(f"[*] probe: rate limited, waiting {wait:.0f}s", flush=True)
                while _now() < _progress["rate_limited_until"] and not _stop_flag:
                    await asyncio.sleep(min(30, _progress["rate_limited_until"] - _now()))
                _progress["rate_limited_until"] = 0.0
                if _stop_flag:
                    return False
                continue
            # other errors mean perms are broken — better to fail fast
            _progress["last_error"] = f"probe {ex.status}: {str(ex)[:80]}"
            return False
        except Exception as ex:
            _progress["last_error"] = f"probe: {ex}"
            return False


# ---------- clone loop ----------

async def clone_loop(channel, source, target, dry=False, quiet=False, probe=True):
    def log(msg):
        print(msg, flush=True)

    async def send(msg):
        if quiet or channel is None:
            return
        try:
            await channel.send(msg)
        except Exception:
            pass

    await source.fetch_emojis()
    await target.fetch_emojis()

    target_names = {e.name for e in target.emojis}
    initial_count = len(target.emojis)
    cap = _cap(target)
    src_total = len(source.emojis)

    _progress.update({
        "status": "running",
        "source_id": source.id,
        "target_id": target.id,
        "source_name": source.name,
        "target_name": target.name,
        "total": src_total,
        "added": 0,
        "skipped": 0,
        "failed": 0,
        "started_at": _now(),
        "last_added": "",
        "last_error": "",
    })
    save_state()

    header = (f"clone start: {source.name} ({src_total}) -> "
              f"{target.name} ({initial_count}/{cap})"
              + (" [dry]" if dry else ""))
    log(header)
    await send(header)

    if not dry and probe:
        log("[*] probing rate limit before bulk...")
        ok = await probe_rate_limit(target)
        if not ok:
            _progress["status"] = "probe failed"
            log("[!] probe failed — stopping before bulk")
            await send("probe failed (perms or hard rate limit). stopped.")
            return

    for emoji in source.emojis:
        if _stop_flag:
            _progress["status"] = "stopped"
            log("[stop] stopped by user")
            save_state()
            await send("clone stopped by user")
            return

        if emoji.name in target_names:
            _progress["skipped"] += 1
            save_state()
            continue

        if initial_count + _progress["added"] >= cap:
            msg = f"target at emoji cap ({cap}/{cap}). stopping."
            log(msg)
            await send(msg)
            _progress["status"] = "capped"
            save_state()
            return

        if dry:
            _progress["added"] += 1
            target_names.add(emoji.name)
            log(f"[dry +{_progress['added']:03}] {emoji.name}")
            continue

        while True:
            if _stop_flag:
                _progress["status"] = "stopped"
                save_state()
                return

            result, extra = await try_add(target, emoji)

            if result == "ok":
                _progress["added"] += 1
                target_names.add(emoji.name)
                _progress["last_added"] = emoji.name
                save_state()
                log(f"[+{_progress['added']:03}] {emoji.name}")
                await asyncio.sleep(random.uniform(*PACING_RANGE))
                break

            elif result == "rate_limited":
                wait = float(extra) + RATE_LIMIT_BUFFER
                _progress["rate_limited_until"] = _now() + wait
                _progress["last_rate_limit_wait"] = wait
                _progress["rate_limit_hits"] += 1
                _progress["status"] = f"rate-limited {wait:.0f}s"
                save_state()
                msg = (f"rate limited. pausing {wait:.0f}s "
                       f"(~{wait/3600:.1f}h) after {_progress['added']} added. "
                       f"will auto-resume.")
                log(msg)
                await send(msg)
                while _now() < _progress["rate_limited_until"] and not _stop_flag:
                    await asyncio.sleep(min(30, _progress["rate_limited_until"] - _now()))
                _progress["rate_limited_until"] = 0.0
                _progress["status"] = "running"
                save_state()
                continue

            elif result == "fetch_failed":
                _progress["failed"] += 1
                _progress["last_error"] = f"fetch failed: {emoji.name}"
                save_state()
                log(f"[!] fetch failed: {emoji.name}")
                break

            elif result == "invalid":
                _progress["failed"] += 1
                _progress["last_error"] = f"invalid: {emoji.name} ({extra})"
                save_state()
                log(f"[!] invalid: {emoji.name} ({extra})")
                break

            elif result == "forbidden":
                _progress["failed"] += 1
                _progress["last_error"] = f"forbidden: {emoji.name} ({extra})"
                save_state()
                log(f"[!] forbidden: {emoji.name} ({extra})")
                break

            else:
                _progress["failed"] += 1
                _progress["last_error"] = f"error: {emoji.name} ({extra})"
                save_state()
                log(f"[!] error: {emoji.name} ({extra})")
                break

    _progress["status"] = "done"
    save_state()
    summary = (f"clone done. added={_progress['added']} "
               f"skipped={_progress['skipped']} failed={_progress['failed']}")
    log(summary)
    await send(summary)


# ---------- web CMS ----------

def cms_authorized(request) -> bool:
    if not CMS_TOKEN:
        return True
    token = request.query.get("token", "") or request.headers.get("X-Token", "")
    return token == CMS_TOKEN


async def cms_api(request):
    if not cms_authorized(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    snapshot = dict(_progress)
    snapshot["now"] = _now()
    snapshot["cooldown_remaining"] = max(
        0.0, _progress.get("rate_limited_until", 0.0) - _now()
    )
    snapshot["bot_online"] = bot.is_ready()
    return web.json_response(snapshot)


async def cms_html(request):
    if not cms_authorized(request):
        return web.Response(text="unauthorized", status=401)
    return web.Response(text=HTML_DASHBOARD, content_type="text/html")


async def cms_healthz(request):
    return web.Response(text="ok")


def start_cms():
    app = web.Application()
    app.router.add_get("/", cms_html)
    app.router.add_get("/api/status", cms_api)
    app.router.add_get("/healthz", cms_healthz)

    async def run():
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, "0.0.0.0", CMS_PORT)
        await site.start()
        print(f"[+] CMS listening on 0.0.0.0:{CMS_PORT}", flush=True)

    asyncio.create_task(run())


HTML_DASHBOARD = """<!doctype html>
<html><head><meta charset="utf-8"><title>Emoji Clone — CMS</title>
<meta name="viewport" content="width=device-width,initial-scale=1">
<style>
  body{font-family:ui-monospace,Menlo,Consolas,monospace;background:#0d0d0f;color:#d0d0d5;padding:24px;max-width:900px;margin:0 auto}
  h1{color:#8be9fd;font-weight:400;border-bottom:1px solid #222;padding-bottom:8px;margin-bottom:16px}
  .banner{padding:14px 18px;border-radius:6px;margin-bottom:18px;font-size:15px;font-weight:bold}
  .banner.ok{background:#133020;color:#7cf29b;border:1px solid #245138}
  .banner.rate{background:#3a1a1a;color:#f28b8b;border:1px solid #5c2828;animation:pulse 1.6s infinite}
  @keyframes pulse{0%,100%{opacity:1}50%{opacity:.7}}
  .grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(180px,1fr));gap:12px;margin-bottom:18px}
  .card{background:#16171a;border:1px solid #232428;border-radius:6px;padding:12px 14px}
  .label{font-size:11px;color:#6c7079;text-transform:uppercase;letter-spacing:.5px;margin-bottom:4px}
  .value{font-size:20px;color:#e5e5ea}
  .value.small{font-size:14px}
  .bucket{margin-top:16px;padding:12px 14px;background:#16171a;border:1px solid #232428;border-radius:6px}
  .bar{height:8px;background:#222;border-radius:4px;overflow:hidden;margin-top:8px}
  .bar>div{height:100%;background:#7cf29b;transition:width .4s}
  .bar>div.low{background:#f2b45a}
  .bar>div.empty{background:#f28b8b}
  pre{white-space:pre-wrap;font-size:12px;color:#6c7079;margin:16px 0 0}
</style></head><body>
<h1>emoji clone — CMS</h1>
<div id="banner" class="banner ok">loading...</div>
<div class="grid">
  <div class="card"><div class="label">status</div><div class="value small" id="status">—</div></div>
  <div class="card"><div class="label">added</div><div class="value" id="added">0</div></div>
  <div class="card"><div class="label">skipped</div><div class="value" id="skipped">0</div></div>
  <div class="card"><div class="label">failed</div><div class="value" id="failed">0</div></div>
  <div class="card"><div class="label">rate-limit hits</div><div class="value" id="hits">0</div></div>
  <div class="card"><div class="label">bot</div><div class="value small" id="bot">—</div></div>
</div>
<div class="bucket">
  <div class="label">emoji-create bucket</div>
  <div id="bucket-str" class="value small">no data yet</div>
  <div class="bar"><div id="bucket-bar" style="width:0%"></div></div>
</div>
<pre id="raw"></pre>
<script>
async function tick(){
  try{
    const qs = location.search || "";
    const r = await fetch("/api/status" + qs);
    const d = await r.json();
    const rem = Math.max(0, d.cooldown_remaining||0);
    const b = document.getElementById("banner");
    if(rem > 0){
      const hh = Math.floor(rem/3600), mm = Math.floor((rem%3600)/60), ss = Math.floor(rem%60);
      b.className = "banner rate";
      b.textContent = "RATE LIMITED — resuming in " +
        String(hh).padStart(2,"0")+":"+String(mm).padStart(2,"0")+":"+String(ss).padStart(2,"0");
    } else {
      b.className = "banner ok";
      b.textContent = "OK — " + (d.status||"idle");
    }
    document.getElementById("status").textContent = d.status || "—";
    document.getElementById("added").textContent = d.added || 0;
    document.getElementById("skipped").textContent = d.skipped || 0;
    document.getElementById("failed").textContent = d.failed || 0;
    document.getElementById("hits").textContent = d.rate_limit_hits || 0;
    document.getElementById("bot").textContent = d.bot_online ? "online" : "offline";
    const bk = d.bucket || {};
    if(bk.limit && bk.remaining !== undefined){
      const pct = Math.max(0, Math.min(100, (parseFloat(bk.remaining)/parseFloat(bk.limit))*100));
      const bar = document.getElementById("bucket-bar");
      bar.style.width = pct + "%";
      bar.className = pct < 10 ? "empty" : pct < 40 ? "low" : "";
      document.getElementById("bucket-str").textContent =
        bk.remaining + "/" + bk.limit + " remaining · reset in " +
        (bk.reset_after||"?") + "s";
    }
    document.getElementById("raw").textContent = JSON.stringify(d, null, 2);
  }catch(e){
    document.getElementById("banner").className = "banner rate";
    document.getElementById("banner").textContent = "CMS fetch failed — bot offline?";
  }
}
tick(); setInterval(tick, 5000);
</script></body></html>
"""


# ---------- commands ----------

@bot.event
async def on_ready():
    print(f"logged in as {bot.user} (id {bot.user.id})", flush=True)
    src = bot.get_guild(DEFAULT_SOURCE)
    tgt = bot.get_guild(DEFAULT_TARGET)
    print(f"source: {src.name if src else DEFAULT_SOURCE}", flush=True)
    print(f"target: {tgt.name if tgt else DEFAULT_TARGET}", flush=True)
    print("commands: !clone | !clone <src> <tgt> | !stop | !status | !ratelimit | !cap", flush=True)

    # auto-resume on start
    if AUTO_RESUME and _progress.get("status") in ("running", "rate-limited"):
        src_id = _progress.get("source_id")
        tgt_id = _progress.get("target_id")
        if src_id and tgt_id:
            src_g = bot.get_guild(int(src_id))
            tgt_g = bot.get_guild(int(tgt_id))
            if src_g and tgt_g:
                print("[*] auto-resuming previous run", flush=True)
                await wait_for_cooldown()
                _running_global_resume(src_g, tgt_g)
                return
    # clear stale running state if no auto-resume
    if _progress.get("status") == "running":
        _progress["status"] = "idle"
        save_state()


def _running_global_resume(source, target):
    global _running, _stop_flag
    if _running:
        return
    _running = True
    _stop_flag = False

    async def runner():
        global _running
        try:
            await clone_loop(None, source, target, dry=False, quiet=True, probe=True)
        except Exception as e:
            print(f"resume crashed: {e}", flush=True)
        finally:
            _running = False

    asyncio.create_task(runner())


@bot.command(name="clone")
async def clone_cmd(ctx, *, args: str = ""):
    global _running, _stop_flag
    if _running:
        await ctx.send("already running. `!stop` first.")
        return

    parts = args.split()
    dry = "--dry" in parts
    quiet = "--quiet" in parts
    no_probe = "--no-probe" in parts
    parts = [p for p in parts if not p.startswith("--")]

    if len(parts) >= 2:
        try:
            source_id = int(parts[0])
            target_id = int(parts[1])
        except ValueError:
            await ctx.send("bad ids. usage: `!clone [src tgt] [--dry] [--quiet] [--no-probe]`")
            return
    else:
        source_id = DEFAULT_SOURCE
        target_id = DEFAULT_TARGET

    if not source_id or not target_id:
        await ctx.send("no default guilds. pass ids: `!clone <src> <tgt>`")
        return

    source = bot.get_guild(source_id)
    target = bot.get_guild(target_id)
    if not source:
        await ctx.send(f"can't see source guild {source_id}")
        return
    if not target:
        await ctx.send(f"can't see target guild {target_id}")
        return

    # honor a persisted cooldown BEFORE starting
    await wait_for_cooldown()

    _running = True
    _stop_flag = False

    async def runner():
        global _running
        try:
            await clone_loop(ctx.channel, source, target,
                             dry=dry, quiet=quiet, probe=not no_probe)
        except Exception as e:
            print(f"clone crashed: {e}", flush=True)
            try:
                await ctx.channel.send(f"clone crashed: {e}")
            except Exception:
                pass
        finally:
            _running = False

    asyncio.create_task(runner())
    await ctx.send(
        f"started. {source.name} -> {target.name}"
        + (" (dry)" if dry else "")
        + (" (quiet)" if quiet else "")
        + (" (no-probe)" if no_probe else "")
    )


@bot.command(name="stop")
async def stop_cmd(ctx):
    global _stop_flag
    if not _running:
        await ctx.send("nothing running")
        return
    _stop_flag = True
    await ctx.send("stopping...")


@bot.command(name="status")
async def status_cmd(ctx):
    p = _progress
    rem = max(0, p.get("rate_limited_until", 0) - _now())
    line = (f"status: **{p['status']}** | added **{p['added']}** | "
            f"skipped **{p['skipped']}** | failed **{p['failed']}** | "
            f"total **{p['total']}** | RL hits **{p['rate_limit_hits']}**")
    if rem > 0:
        line += f" | cooldown **{rem:.0f}s** left"
    await ctx.send(line)


@bot.command(name="ratelimit")
async def ratelimit_cmd(ctx):
    p = _progress
    rem = max(0, p.get("rate_limited_until", 0) - _now())
    b = p.get("bucket", {})
    lines = [
        f"**rate limit state**",
        f"cooldown remaining: **{rem:.0f}s** (~{rem/3600:.1f}h)",
        f"last wait: **{p.get('last_rate_limit_wait', 0):.0f}s**",
        f"total 429 hits: **{p.get('rate_limit_hits', 0)}**",
    ]
    if b:
        lines.append(f"bucket: **{b.get('remaining', '?')}/{b.get('limit', '?')}** "
                     f"reset in {b.get('reset_after', '?')}s "
                     f"(id `{b.get('bucket', '?')}`)")
    else:
        lines.append("bucket: no data yet (no API calls made)")
    await ctx.send("\n".join(lines))


@bot.command(name="cap")
async def cap_cmd(ctx, guild_id: int = None):
    gid = guild_id or DEFAULT_TARGET
    g = bot.get_guild(gid)
    if not g:
        await ctx.send(f"can't see guild {gid}")
        return
    cap = _cap(g)
    await ctx.send(
        f"**{g.name}**: {len(g.emojis)}/{cap} emojis · "
        f"tier {g.premium_tier} · {g.premium_subscription_count} boosts"
    )


@bot.command(name="emojis")
async def emojis_cmd(ctx, guild_id: int = None):
    await cap_cmd(ctx, guild_id)


@bot.command(name="reset-cooldown")
async def reset_cooldown_cmd(ctx):
    _progress["rate_limited_until"] = 0.0
    _progress["status"] = "idle" if not _running else _progress["status"]
    save_state()
    await ctx.send("cooldown cleared. next `!clone` will fire immediately.")


# ---------- boot ----------

def main():
    if not TOKEN:
        print("set DISCORD_TOKEN in environment variables", flush=True)
        sys.exit(1)
    load_state()
    start_cms()
    bot.run(TOKEN)


if __name__ == "__main__":
    main()
