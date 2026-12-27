#!/usr/bin/env python3
"""每天采集一条真实记录，生成全部静态产物，供 Cloudflare Workers / Pages 静态托管部署。

原则：绝不编造数字。拿不到的数据就留空或标记 missing，页面会如实呈现。

数据来源：
  - 自探测（必做，不需要任何凭证）：请求站点首页，记录是否可达与响应延迟
  - Cloudflare Analytics（可选增强）：请求数与来源地区，需要 CF_API_TOKEN + CF_ZONE_ID
  - 今日一句（可选）：调用 ai_note.js 把当天数据写成一句观察，需要 DASHSCOPE_API_KEY

日期与时区：
  业务日期一律用 Asia/Shanghai（biz_today()），不受服务器本地时区影响。
  探测日期和流量统计日期天然不同：探测写「今天」，Cloudflare 流量只取「已经完整结束的日子」。
  每条记录里的 requests / sources 永远属于该记录自己的 date，不会错位。

字段语义（前端按此理解，不要改）：
  ok          本次探测是否可达
  probed      本次是否取得有效延迟测量
  latency_ms  有效测量值；没有有效测量时为 null，绝不沿用历史值，也绝不写 0
  missing     脚本当天没跑（没有任何探测数据），与「探测失败」是两回事
  requests    该日期的 Cloudflare 请求数；没有就整个字段不写
  sources     该日期的来源地区分布；没有就整个字段不写

产物：
  data/history.json / history.js   全量历史（后者让页面双击打开也能读）
  api/today.json                   今日记录
  rss.xml                          最近 10 天的订阅源
  badge.svg                        可嵌入别处的在线天数徽章

常用命令：
  python collect.py                采集 / 更新今天（真实数据）
  python collect.py --reset        清空历史，从今天真实开始（上线时用）
  python collect.py --publish      采集后自动 git commit + push
  python collect.py --no-ai        临时跳过今日一句
  python collect.py --traffic-days 30   额外补采最近 30 天的 Cloudflare 流量（只补流量，不动探测）
  python collect.py --seed 128     生成演示历史，仅用于本地预览界面

仓库：https://github.com/D6326/Tick
服务器 cron（国内机器只做出站，不做网站源站）：
  git clone https://github.com/D6326/Tick.git /srv/tick
  0 5 * * * cd /srv/tick && python3 collect.py --publish >> /var/log/collect.log 2>&1
  （建议放在凌晨 5 点而不是 0 点：0 点时 Cloudflare 前一天的统计往往还没结算完）
"""

import argparse
import json
import math
import os
import random
import shutil
import subprocess
import time
import urllib.error
import urllib.request
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from xml.sax.saxutils import escape as xml_escape

try:
    from zoneinfo import ZoneInfo

    BIZ_TZ = ZoneInfo("Asia/Shanghai")
except Exception:  # 缺 tzdata（常见于 Windows）时退回固定偏移；上海自 1991 年起无夏令时，等价
    BIZ_TZ = timezone(timedelta(hours=8), "Asia/Shanghai")


def biz_now():
    """业务时间一律用 Asia/Shanghai，不受服务器本地时区影响。"""
    return datetime.now(BIZ_TZ)


def biz_today():
    return biz_now().date()

ROOT = Path(__file__).resolve().parent
DATA_DIR = ROOT / "data"
API_DIR = ROOT / "api"
JSON_PATH = DATA_DIR / "history.json"
JS_PATH = DATA_DIR / "history.js"
CONFIG_PATH = ROOT / "site.config.json"
AI_SCRIPT = ROOT / "ai_note.js"


def load_env():
    """极简 .env 读取，不引入第三方依赖；真实环境变量优先级更高。"""
    env = ROOT / ".env"
    if not env.exists():
        return
    for line in env.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


load_env()


def load_config():
    cfg = {
        "domain": "your.domain",
        "title": "一格",
        "title_en": "Tick",
        "description": "一天一格，从上线那天起。",
        "language": "zh-CN",
    }
    if CONFIG_PATH.exists():
        cfg.update(json.loads(CONFIG_PATH.read_text(encoding="utf-8")))
    override = os.getenv("SITE_DOMAIN")
    if override:
        cfg["domain"] = override
    return cfg


CONFIG = load_config()
CF_TOKEN = os.getenv("CF_API_TOKEN", "")
CF_ZONE = os.getenv("CF_ZONE_ID", "")

_site_url_env = os.getenv("SITE_URL")
if _site_url_env is not None:
    # 允许显式写 off / none 彻底关闭探测
    SITE_URL = "" if _site_url_env.strip().lower() in ("off", "none", "0", "false") else _site_url_env
else:
    SITE_URL = "https://" + CONFIG["domain"] if CONFIG["domain"] != "your.domain" else ""

# Cloudflare 的机器人防护会拦截 Python-urllib 的默认 User-Agent（直接 403），
# 自探测必须带上可识别的 UA，否则每天都会被误判成「未响应」。
PROBE_UA = "tick-probe/1.0 (+https://" + CONFIG["domain"] + ")"

CF_QUERY = """query DailyTraffic($zoneTag: String!, $since: String!, $until: String!, $limit: Int!) {
  viewer {
    zones(filter: {zoneTag: $zoneTag}) {
      httpRequests1dGroups(filter: {date_geq: $since, date_lt: $until}, limit: $limit, orderBy: [date_ASC]) {
        dimensions { date }
        sum { requests countryMap { clientCountryName requests } }
      }
    }
  }
}"""

# 来源地区按真实国家代码原样保留，不折叠成 OTHER：
# 折叠会丢掉「新出现了哪个地区」这个信息，而它正是长期观察里值得记录的变化。
MAX_SOURCES_PER_DAY = 60


def ensure_meta(store):
    store["domain"] = CONFIG["domain"]
    store["site"] = CONFIG
    store.setdefault("mode", "live")
    return store


def load():
    if JSON_PATH.exists():
        return json.loads(JSON_PATH.read_text(encoding="utf-8"))
    return {"since": biz_today().isoformat(), "days": []}


def save(store):
    ensure_meta(store)
    store["updated_at"] = biz_now().isoformat(timespec="seconds")
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    text = json.dumps(store, ensure_ascii=False, indent=2)
    JSON_PATH.write_text(text + "\n", encoding="utf-8")
    # 同时输出 JS，让 index.html 用 file:// 双击打开也能读到数据（绕开 fetch 的 CORS 限制）
    JS_PATH.write_text("window.SITE_DATA = " + text + ";\n", encoding="utf-8")
    write_outputs(store)


def day_label(d):
    parts = [d["date"]]
    if d.get("missing"):
        parts.append("未记录")
    else:
        if d.get("ok") is False:
            parts.append("未响应")
        elif d.get("probed") and d.get("latency_ms") is not None:
            parts.append(f"{d['latency_ms']} ms")
        if d.get("requests") is not None:
            parts.append(f"{d['requests']} 次请求")
    if d.get("note"):
        parts.append(d["note"])
    return " · ".join(parts)


def write_outputs(store):
    """把三个出口生成成真实可访问的静态文件；字段按实际拿到的写，缺就缺。"""
    days = store["days"]
    if not days:
        return
    API_DIR.mkdir(parents=True, exist_ok=True)
    last = days[-1]
    domain = CONFIG["domain"]
    base = "https://" + domain

    payload = {"domain": domain, "generated_at": store["updated_at"], **last}
    (API_DIR / "today.json").write_text(
        json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )

    items = []
    for d in reversed(days[-10:]):
        items.append(
            "  <item>\n"
            f"    <title>{xml_escape(day_label(d))}</title>\n"
            f"    <link>{xml_escape(base)}/#{d['date']}</link>\n"
            f'    <guid isPermaLink="false">{xml_escape(domain + ":" + d["date"])}</guid>\n'
            f"    <pubDate>{d['date']}T00:00:00+08:00</pubDate>\n"
            "  </item>"
        )
    rss = (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        '<rss version="2.0"><channel>\n'
        f"  <title>{xml_escape(CONFIG['title'])}</title>\n"
        f"  <link>{xml_escape(base)}</link>\n"
        f"  <description>{xml_escape(CONFIG['description'])}</description>\n"
        + "\n".join(items)
        + "\n</channel></rss>\n"
    )
    (ROOT / "rss.xml").write_text(rss, encoding="utf-8")

    online = sum(1 for d in days if d.get("ok"))
    badge = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="150" height="20" role="img" '
        f'aria-label="在线 {online} 天">\n'
        '  <rect width="76" height="20" rx="3" fill="#333"/>\n'
        '  <rect x="76" width="74" height="20" rx="3" fill="#059669"/>\n'
        '  <path d="M76 0h4v20h-4z" fill="#059669"/>\n'
        '  <g fill="#fff" text-anchor="middle" font-family="Verdana,DejaVu Sans,sans-serif" font-size="11">\n'
        f'    <text x="38" y="14">在线天数</text>\n'
        f'    <text x="113" y="14">{online} 天</text>\n'
        "  </g>\n</svg>\n"
    )
    (ROOT / "badge.svg").write_text(badge, encoding="utf-8")


def cf_post(body):
    req = urllib.request.Request(
        "https://api.cloudflare.com/client/v4/graphql",
        data=json.dumps(body).encode("utf-8"),
        headers={
            "Authorization": "Bearer " + CF_TOKEN,
            "Content-Type": "application/json",
        },
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=20) as resp:
        return json.loads(resp.read().decode("utf-8"))


def cf_configured():
    return bool(CF_TOKEN and CF_ZONE)


def fetch_cloudflare_range(since, until):
    """可选增强：取 [since, until) 区间内每一天的请求数与来源地区。

    只应该传入已经完整结束的日期；当天或未结算完的统计不要当完整日用。
    返回 { "YYYY-MM-DD": {"requests": int, "sources": {...}}, ... }。
    任何异常都返回空字典，主流程不受影响。
    """
    if not cf_configured():
        return {}
    span = (until - since).days
    if span <= 0:
        return {}
    variables = {
        "zoneTag": CF_ZONE,
        "since": since.isoformat(),
        "until": until.isoformat(),
        "limit": max(span, 1) + 2,
    }
    for attempt in range(3):
        try:
            data = cf_post({"query": CF_QUERY, "variables": variables})
            if data.get("errors"):
                raise RuntimeError(str(data["errors"])[:200])
            zones = (data.get("data") or {}).get("viewer", {}).get("zones") or []
            if not zones:
                raise RuntimeError("Zone ID 查不到对应域名，请核对 CF_ZONE_ID")
            groups = zones[0].get("httpRequests1dGroups") or []
            out = {}
            for group in groups:
                day = str(group["dimensions"]["date"])[:10]
                total = int((group.get("sum") or {}).get("requests") or 0)
                sources = {}
                for row in (group.get("sum") or {}).get("countryMap") or []:
                    code = (row.get("clientCountryName") or "OTHER").upper()
                    sources[code] = sources.get(code, 0) + int(row.get("requests") or 0)
                if sources:
                    # 极端情况下国家数过多时按请求量截断，避免单日数据体积失控
                    if len(sources) > MAX_SOURCES_PER_DAY:
                        top = sorted(sources.items(), key=lambda kv: -kv[1])[:MAX_SOURCES_PER_DAY]
                        rest = sum(v for _, v in sorted(sources.items(), key=lambda kv: -kv[1])[MAX_SOURCES_PER_DAY:])
                        sources = dict(top)
                        if rest:
                            sources["OTHER"] = sources.get("OTHER", 0) + rest
                else:
                    # countryMap 为空但有请求数：如实记总数，地区留空，不凭空编一个地区
                    sources = {}
                out[day] = {"requests": total, "sources": sources}
            return out
        except urllib.error.HTTPError as err:
            detail = ""
            try:
                detail = err.read().decode("utf-8", "replace")[:200]
            except Exception:
                pass
            message = f"HTTP {err.code} {detail}".strip()
            if err.code in (401, 403):
                message += "（Token 无效或缺少 Analytics 读取权限）"
            if attempt == 2:
                print(f"Cloudflare 统计获取失败（本次跳过，不影响探测记录）：{message}")
            else:
                time.sleep(2 ** attempt)
        except Exception as err:
            if attempt == 2:
                print(f"Cloudflare 统计获取失败（本次跳过，不影响探测记录）：{err}")
            else:
                time.sleep(2 ** attempt)
    return {}


def probe_site():
    """自探测：请求站点首页，返回 (延迟或 None, 是否可达, 失败原因或 None)。

    探 3 次取最快的一次；全部失败视为当天未响应（ok=False），
    但仍写入一条记录，时间序列不会出现空洞。
    """
    if not SITE_URL:
        return None, False, "未配置站点地址"
    best = None
    last_error = None
    for _ in range(3):
        try:
            req = urllib.request.Request(SITE_URL, headers={"User-Agent": PROBE_UA})
            start = time.perf_counter()
            with urllib.request.urlopen(req, timeout=10) as resp:
                resp.read(1)
            cost = int((time.perf_counter() - start) * 1000)
            if best is None or cost < best:
                best = cost
            last_error = None
        except Exception as err:
            last_error = f"{type(err).__name__}: {err}"[:160]
    return best, best is not None, (None if best is not None else last_error)


def collect_probe(day):
    """只做自探测，产出今天这条记录的骨架。

    延迟拿不到就写 null，绝不沿用历史值，也不写 0 ——
    否则前端会把「没测到」当成「测到 0 毫秒」。
    """
    latency, ok, error = probe_site()
    record = {
        "date": day.isoformat(),
        "ok": ok,
        "probed": latency is not None,
        "latency_ms": latency,  # None 会写成 JSON null
        "src": "probe",
    }
    if error:
        record["probe_error"] = error
    return record


def apply_traffic(store, traffic):
    """把 Cloudflare 流量写回对应日期的记录。

    流量只补进已有记录里日期匹配的那一条；没有记录的日子不凭空造探测数据，
    而是补一条只有流量的记录并标 missing=True（脚本当天没跑，但流量是真实的）。
    """
    if not traffic:
        return 0
    by_date = {d["date"]: d for d in store["days"]}
    updated = 0
    for day, data in sorted(traffic.items()):
        rec = by_date.get(day)
        if rec is None:
            rec = {"date": day, "missing": True}
            store["days"].append(rec)
            by_date[day] = rec
        rec["requests"] = data["requests"]
        if data["sources"]:
            rec["sources"] = data["sources"]
        else:
            rec.pop("sources", None)
        rec["src"] = "cloudflare"
        updated += 1
    store["days"].sort(key=lambda d: d["date"])
    return updated


def make_note(record, total_days, recent=None):
    """可选步骤：调用 ai_note.js 把当天数据写成一句观察。

    只发这几个非敏感统计数字；缺 key / 缺 node / 超时 / 失败一律返回 None，
    主流程照常写库，绝不因为 AI 挂掉而丢掉一天的数据。
    """
    if not os.getenv("DASHSCOPE_API_KEY"):
        return None
    node = shutil.which("node")
    if not node or not AI_SCRIPT.exists():
        print("跳过今日一句：未找到 node 或 ai_note.js")
        return None

    payload = {
        k: record[k]
        for k in ("date", "ok", "probed", "latency_ms", "requests", "sources")
        if k in record and record[k] is not None
    }
    payload["days_recorded"] = total_days
    if recent:
        payload["recent"] = recent
    try:
        proc = subprocess.run(
            [node, str(AI_SCRIPT)],
            input=json.dumps(payload, ensure_ascii=False),
            capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=60,
        )
        if proc.returncode == 0 and proc.stdout.strip():
            return proc.stdout.strip()
        if proc.returncode == 1:
            lines = proc.stderr.strip().splitlines()
            print("今日一句生成失败，已跳过：" + (lines[-1] if lines else "未知错误"))
        return None
    except Exception as err:
        print("今日一句跳过：" + str(err))
        return None


# ---------- 以下仅供 --seed 本地预览界面使用，真实运行不会调用 ----------

def rng_for(day):
    return random.Random(int(day.strftime("%Y%m%d")))


def make_sources(rng, total, allow_foreign):
    if not allow_foreign or rng.random() < 0.35:
        return {"CN": total}
    keys = ["CN", "US", "SG", "DE", "JP", "OTHER"]
    weights = [0.62, 0.14, 0.09, 0.06, 0.05, 0.04]
    counts = {k: int(total * w * rng.uniform(0.6, 1.4)) for k, w in zip(keys, weights)}
    counts["CN"] = max(0, counts["CN"] + total - sum(counts.values()))
    return {k: v for k, v in counts.items() if v > 0}


def demo_day(day, index):
    """演示数据：周末低谷、偶发尖峰、一个几乎无人来访的日子和两次故障。"""
    rng = rng_for(day)
    total = 34 + int(28 * (1 + math.sin(index / 9))) + rng.randint(-10, 14)
    if day.weekday() >= 5:
        total = int(total * 0.62)
    if index % 37 == 0:
        total += 180
    if index == 46:
        total = 3
    total = max(1, total)
    ok = index not in (52, 91)
    latency = 62 + rng.randint(0, 55) + (230 if not ok else 0)
    return {
        "date": day.isoformat(),
        "ok": ok,
        "latency_ms": latency,
        "probed": True,
        "requests": total,
        "sources": make_sources(rng, total, allow_foreign=index >= 16),
        "src": "demo",
    }


def seed(count):
    today = biz_today()
    first = today - timedelta(days=count - 1)
    days = [demo_day(first + timedelta(days=i), i) for i in range(count)]
    save({"since": first.isoformat(), "days": days, "mode": "demo"})
    print(f"已生成 {count} 天演示历史：{first} → {today}（仅供预览界面，上线前用 --reset 清掉）")


def backfill(store, today):
    """断档标记：脚本没跑或 push 失败的日子记为 missing，绝不编造数据。

    已经存在记录的日子不动（哪怕它只有流量没有探测）。
    """
    existing = {d["date"] for d in store["days"]}
    start = date.fromisoformat(store["since"])
    marked = 0
    cursor = start
    while cursor <= today:
        if cursor.isoformat() not in existing:
            store["days"].append({"date": cursor.isoformat(), "missing": True})
            marked += 1
        cursor += timedelta(days=1)
    store["days"].sort(key=lambda d: d["date"])
    return marked


def publish():
    """采集完成后提交并推送，Cloudflare 会自动重新部署。"""
    if not (ROOT / ".git").exists():
        print("跳过 publish：当前目录还不是 git 仓库（先 git init 并绑定 remote）")
        return

    def git(*args):
        return subprocess.run(
            ["git", *args], cwd=ROOT, capture_output=True, text=True,
            encoding="utf-8", errors="replace",
        )

    # 先拉取远端再提交：本地一旦落后，push 会被直接拒绝，站点就停止更新了。
    # --autostash 是必须的，此刻 data/ 里已经是本次采集的未提交改动。
    for attempt in range(3):
        pull = git("pull", "--rebase", "--autostash")
        if pull.returncode == 0:
            break
        if attempt < 2:
            time.sleep(2 ** (attempt + 1))
    else:
        git("rebase", "--abort")  # 冲突时别把半截 rebase 状态提交上去
        lines = pull.stderr.strip().splitlines()
        print("拉取远端失败，已放弃本次推送：" + (lines[-1] if lines else "未知错误"))
        print("本地数据已保存，下次运行会一并推送，不会丢记录")
        return

    git("add", "-A")
    commit = git("commit", "-m", "daily: " + biz_today().isoformat())
    print("已提交本次数据" if commit.returncode == 0 else "没有新变更，跳过提交")
    # 国内机器 push 境外仓库偶发超时，重试 3 次；即使全失败，本地数据也已保存
    for attempt in range(3):
        push = git("push")
        if push.returncode == 0:
            print("已推送，Cloudflare 将自动重新部署")
            return
        if attempt < 2:
            wait = 2 ** (attempt + 1)
            print(f"推送失败，{wait} 秒后重试（{attempt + 1}/3）")
            time.sleep(wait)
    lines = push.stderr.strip().splitlines()
    print("推送最终失败：" + (lines[-1] if lines else "未绑定 remote"))
    print("本地数据已保存，下次运行会一并推送，不会丢记录")


def run():
    parser = argparse.ArgumentParser()
    parser.add_argument("--seed", type=int, help="生成演示历史，仅本地预览用")
    parser.add_argument("--no-ai", action="store_true", help="跳过今日一句的 AI 步骤")
    parser.add_argument("--publish", action="store_true", help="采集后自动 git commit + push")
    parser.add_argument("--reset", action="store_true", help="清空历史，从今天真实开始")
    parser.add_argument(
        "--traffic-days", type=int, default=2,
        help="补采最近 N 个已结束日期的 Cloudflare 流量（默认 2，即昨天和前天）",
    )
    args = parser.parse_args()
    if args.seed:
        seed(args.seed)
        return

    today = biz_today()

    if args.reset:
        store = {"since": today.isoformat(), "days": []}
        print("已清空历史，从今天真实开始累积")
    else:
        store = load()
    marked = 0 if args.reset else backfill(store, today)
    index = (today - date.fromisoformat(store["since"])).days
    previous = next((d for d in store["days"] if d["date"] == today.isoformat()), {})

    # 1) 自探测：永远只写今天这条，延迟拿不到就是 null
    record = collect_probe(today)

    # 2) Cloudflare 流量：只取已经完整结束的日期，绝不把当天未结算的统计当完整日
    traffic_days = max(1, args.traffic_days)
    until = today                      # 不含今天
    since = today - timedelta(days=traffic_days)
    if not cf_configured():
        print("未配置 CF_API_TOKEN / CF_ZONE_ID：本次不采集访问量，页面会如实显示「暂无数据」")
    else:
        traffic = fetch_cloudflare_range(since, until)
        got = apply_traffic(store, traffic)
        if got:
            print(f"已补齐 {got} 天的 Cloudflare 流量（{since} → {until - timedelta(days=1)}）")
        else:
            print(f"Cloudflare 未返回 {since} → {until - timedelta(days=1)} 的数据")

    if previous.get("note"):
        record["note"] = previous["note"]  # 幂等：同一天重跑不重复调用模型
    elif not args.no_ai:
        recent = [
            {k: d[k] for k in ("date", "ok", "latency_ms", "requests") if k in d and d[k] is not None}
            for d in store["days"][-7:]
            if not d.get("missing")
        ]
        note = make_note(record, index + 1, recent=recent or None)
        if note:
            record["note"] = note

    store["days"] = [d for d in store["days"] if d["date"] != today.isoformat()]
    store["days"].append(record)
    store["days"].sort(key=lambda d: d["date"])
    has_traffic = any(d.get("requests") is not None for d in store["days"])
    store["mode"] = "full" if has_traffic else "live"
    save(store)

    status = "可达" if record["ok"] else "未响应"
    print(f"今日记录已写入（{today}）：{status}"
          + (f" / {record['latency_ms']} ms" if record["probed"] else " / 未测得延迟")
          + (f"；标记 {marked} 天断档" if marked else "")
          + ("；含今日一句" if record.get("note") else ""))
    if args.publish:
        publish()


if __name__ == "__main__":
    run()
