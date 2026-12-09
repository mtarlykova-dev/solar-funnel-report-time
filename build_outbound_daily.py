#!/usr/bin/env python3
"""
Ежедневный отчёт Outbound по менеджерам → docs/outbound/data.enc.json (страница docs/outbound/).

По каждому дню (МСК) × менеджеру × базе — списки сделок по метрикам из журнала событий amoCRM:

  База           поле сделки «Источник»: «Мероприятия» → меро, всё остальное (и пусто) → холод.
  Менеджер       ответственный по сделке.
  Новых          сделки Outbound, созданные в этот день самим ответственным (назначенные кем-то другим не считаются)
                 + сделки, которые ответственный сам вернул в работу из «Отказа» или из другой воронки.
  Первичные      исходящее сообщение, письмо или звонок в этот день, а раньше исходящих не было ни разу
                 (ни в сделке, ни в её контактах).
  Повторные      исходящее менеджера в этот день, исходящие уже были раньше, и сделка на начало дня стояла
                 на раннем этапе («Холодная база» / «Выход на ЛПР»). Те, с кем идут переговоры, не считаются.
  Ответили       входящее сообщение в этот день по сделке, стоявшей на начало дня на раннем этапе
                 (все ответы: отказы, «давайте позже», «интересно»).
  Проявили инт.  переход в этот день с раннего этапа на любой этап дальше (кроме «Отказа»).
  Встреча назн., проведена, КП, договор, активация, пополнение, оплата —
                 сделка в этот день ВПЕРВЫЕ попала на этап (повторные заходы не считаются).
  Отказы         переход в «Отказ» в этот день.

Каждая сделка в каждой метрике считается один раз за день. Сообщения Wazzup приходят в amo без автора
(created_by = 0), поэтому все исходящие сообщения, письма и звонки считаются касаниями,
а входящие — ответами.

Инкрементально: прошлый срез берётся с сайта (расшифровывается тем же паролем), пересчитываются
последние RECALC_DAYS дней и дни, которых в срезе нет. Сегодняшний день — неполный.

Запуск: AMO_TOKEN=... REPORT_PASSWORD=... python build_outbound_daily.py [--full] [--from 2026-11-01]
"""

import argparse
import base64
import bisect
import json
import os
import sys
import traceback
from datetime import date, datetime, timedelta, timezone

import requests

import build_report
from build_report import api, paginate, load_users, norm, ENC_ITER, load_calendar

PIPELINE_ID = int(os.environ.get("OUTBOUND_PIPELINE_ID") or 10358098)
FROM = os.environ.get("OUTBOUND_FROM") or "2026-11-01"
RECALC_DAYS = 3
VERSION = 3                                       # меняется при смене логики — прошлый срез пересчитывается целиком
EXCLUDE_MANAGERS = ["Марина Тарлыкова", "Екатерина Гаврилова"]           # ответственные, которых нет в отчёте
PLAN_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "outbound_plan.json")
AI_MODEL = os.environ.get("OUTBOUND_AI_MODEL") or "claude-sonnet-5-5"
SOURCE_FIELD = "Источник"
EVENTS_VALUE = "мероприят"                        # значение «Источника» для базы «Мероприятия»
EARLY_STAGES = ["Холодная база", "Выход на ЛПР"]  # ранние этапы — интерес ещё не проявлен
# Метрика → ключевое слово в названии этапа. Если подходит несколько — берётся первый по порядку воронки.
STAGE_METRICS = [
    ("meet_set", "назнач"),
    ("meet_done", "проведен"),
    ("kp", "кп"),
    ("contract", "договор"),
    ("activation", "активац"),
    ("topup", "пополн"),
    ("payment", "оплат"),
]
TOUCH_KINDS = ("chat_message", "mail", "sms", "call")     # какие события считаются перепиской
TOUCH_FALLBACK = (["incoming_chat_message"], ["outgoing_chat_message"])
LABELS = {
    "new": "Заведено новых", "first": "Первичных уникальных", "repeat": "Повторных уникальных",
    "replied": "Ответили", "interest": "Проявили интерес", "meet_set": "Назначили встречу",
    "meet_done": "Провели встречу", "kp": "Отправили КП", "contract": "Договор",
    "activation": "Активация", "topup": "Пополнение", "payment": "Оплата", "lost": "Отказы",
    "touches": "Касания (первичные + повторные)",
}

MSK = timezone(timedelta(hours=3))
LOST, WON = 143, 142
ROOT = os.path.dirname(os.path.abspath(__file__))
OUT_DIR = os.path.join(ROOT, "docs", "outbound")
ENC_OUT = os.path.join(OUT_DIR, "data.enc.json")
STATUS_OUT = os.path.join(OUT_DIR, "status.json")
PREV_URL = os.environ.get("OUTBOUND_PREV_URL",
                          "https://mtarlykova-dev.github.io/solar-funnel-report-time/outbound/data.enc.json")


# ── структура воронки ─────────────────────────────────────────────────────────

def load_structure():
    pipe = api(f"/leads/pipelines/{PIPELINE_ID}")
    statuses = sorted(pipe["_embedded"]["statuses"], key=lambda s: s.get("sort", 0))
    print(f"Воронка «{pipe['name']}» ({PIPELINE_ID}): " + " → ".join(s["name"] for s in statuses))

    early = {s["id"] for s in statuses if s.get("type") == 1}           # «Неразобранное»
    for nm in EARLY_STAGES:
        found = [s for s in statuses if norm(s["name"]) == norm(nm)]
        if not found:
            raise RuntimeError(f"В воронке нет этапа «{nm}» — поправьте EARLY_STAGES")
        early.update(s["id"] for s in found)

    stage_of, mapping = {}, {}
    for metric, kw in STAGE_METRICS:
        found = [s for s in statuses if kw in norm(s["name"]) and s["id"] not in {LOST, WON} | early]
        if not found and metric == "payment":
            found = [s for s in statuses if s["id"] == WON]
        if not found:
            raise RuntimeError(f"Нет этапа для «{LABELS[metric]}» (ищу «{kw}») — поправьте STAGE_METRICS")
        if len(found) > 1:
            print(f"  ! «{LABELS[metric]}»: подходит несколько этапов "
                  f"({', '.join(s['name'] for s in found)}), беру первый")
        stage_of[found[0]["id"]] = metric
        mapping[metric] = found[0]["name"]
        print(f"  {LABELS[metric]:<20} ← этап «{found[0]['name']}»")

    fields = list(paginate("/leads/custom_fields", {"limit": 250}, "custom_fields"))
    src = [f for f in fields if norm(f["name"]) == norm(SOURCE_FIELD)]
    if not src:
        raise RuntimeError(f"Нет поля сделки «{SOURCE_FIELD}»")
    print(f"  Поле «{SOURCE_FIELD}»: id {src[0]['id']}" + (f" (полей с таким именем {len(src)}, беру первое)"
                                                         if len(src) > 1 else ""))
    return {"early": early, "stage_of": stage_of, "source_fid": src[0]["id"], "mapping": mapping,
            "pipeline": pipe["name"], "early_names": [s["name"] for s in statuses if s["id"] in early]}


def touch_types():
    inc, out = [], []
    try:
        data = api("/events/types", {"language_code": "ru"}) or {}
        for t in data.get("_embedded", {}).get("events_types", []):
            k = str(t.get("key") or t.get("type"))
            if any(x in k for x in TOUCH_KINDS):
                (inc if k.startswith("incoming_") else out if k.startswith("outgoing_") else []).append(k)
    except RuntimeError as e:
        print(f"! Типы событий недоступны ({e})")
    if not inc or not out:
        inc, out = TOUCH_FALLBACK
    return inc, out


# ── загрузка ──────────────────────────────────────────────────────────────────

def events(types, t_from, t_to, entity=None, entity_ids=None, limit=100, one_page=False):
    params = [("limit", limit), ("filter[created_at][from]", t_from), ("filter[created_at][to]", t_to)]
    params += [("filter[type][]", t) for t in types]
    if entity:
        params.append(("filter[entity][]", entity))
        params += [("filter[entity_id][]", i) for i in entity_ids]
    if one_page:
        return ((api("/events", params) or {}).get("_embedded", {}).get("events", []))
    return list(paginate("/events", params, "events"))


def status_of(v):
    try:
        st = v[0]["lead_status"]
        return st.get("pipeline_id"), st.get("id")
    except (KeyError, IndexError, TypeError):
        return None, None


def by_ids(path, key, ids, with_=None):
    out, ids = {}, sorted(ids)
    for i in range(0, len(ids), 200):
        params = [("limit", 250)] + [("filter[id][]", x) for x in ids[i:i + 200]]
        if with_:
            params.append(("with", with_))
        for x in (api(path, params) or {}).get("_embedded", {}).get(key, []):
            out[x["id"]] = x
    return out


def had_before(entity, eid, types, t0):
    return bool(events(types, 0, t0 - 1, entity, [eid], limit=1, one_page=True))


def day_start(d):
    return int(datetime(d.year, d.month, d.day, tzinfo=MSK).timestamp())


def dkey(ts):
    return datetime.fromtimestamp(ts, MSK).strftime("%Y-%m-%d")


# ── расчёт периода ────────────────────────────────────────────────────────────

def build_range(d0, d1, st, inc_types, out_types, users, now):
    """Метрики за дни d0..d1 включительно → ({день: [строки]}, {сделка: инфо})."""
    t_start, t_end = day_start(d0), day_start(d1) + 86400
    early, stage_of, pid = st["early"], st["stage_of"], PIPELINE_ID

    s_ev = sorted((e for e in events(["lead_status_changed"], t_start, now)
                   if e.get("entity_type") in ("lead", "leads")), key=lambda e: e["created_at"])
    rng_s = [e for e in s_ev if e["created_at"] < t_end]
    touches = events(inc_types + out_types, t_start, t_end - 1)
    created = list(paginate("/leads", [("limit", 250), ("filter[pipeline_id][]", pid),
                                       ("filter[created_at][from]", t_start),
                                       ("filter[created_at][to]", t_end - 1)], "leads"))
    print(f"{d0:%d.%m.%Y}–{d1:%d.%m.%Y}: смен этапа {len(rng_s)}, сообщений {len(touches)}, "
          f"создано сделок {len(created)}")

    c_ids = {e["entity_id"] for e in touches if e.get("entity_type") in ("contact", "contacts")}
    contacts = by_ids("/contacts", "contacts", c_ids, "leads") if c_ids else {}
    lead_ids = {e["entity_id"] for e in rng_s} | {l["id"] for l in created} | \
               {e["entity_id"] for e in touches if e.get("entity_type") in ("lead", "leads")}
    for c in contacts.values():
        lead_ids |= {x["id"] for x in c.get("_embedded", {}).get("leads", [])}
    leads = by_ids("/leads", "leads", lead_ids, "contacts")
    for l in created:
        leads.setdefault(l["id"], l)

    in_pipe = {e["entity_id"] for e in rng_s
               if pid in (status_of(e.get("value_after"))[0], status_of(e.get("value_before"))[0])}
    ours = {i: l for i, l in leads.items() if l.get("pipeline_id") == pid or i in in_pipe}

    def contact_lead(cid):
        ls = [ours[x["id"]] for x in contacts.get(cid, {}).get("_embedded", {}).get("leads", []) if x["id"] in ours]
        if not ls:
            return None
        ls.sort(key=lambda l: (l.get("status_id") not in (WON, LOST), l.get("updated_at", 0)), reverse=True)
        return ls[0]["id"]

    # этап сделки на момент ts: value_before первой смены этапа после ts, иначе текущий
    ev_by = {}
    for e in s_ev:
        ev_by.setdefault(e["entity_id"], []).append(e)
    ev_ts = {lid: [e["created_at"] for e in lst] for lid, lst in ev_by.items()}

    def early_at(lid, ts):
        l = ours[lid]
        if l.get("created_at", 0) >= ts:
            return True
        lst = ev_by.get(lid, [])
        i = bisect.bisect_left(ev_ts.get(lid, []), ts)
        p, s = status_of(lst[i]["value_before"]) if i < len(lst) else (l.get("pipeline_id"), l.get("status_id"))
        return p == pid and s in early

    res = {}   # день → сделка → метрики

    def add(ts, lid, m):
        res.setdefault(dkey(ts), {}).setdefault(lid, set()).add(m)

    # новые
    for l in created:
        if l["id"] in ours and l.get("created_by") and l["created_by"] == l.get("responsible_user_id"):
            add(l["created_at"], l["id"], "new")

    # переписка
    out_any, out_mgr, inc_ev = {}, {}, {}   # out_mgr — дни с исходящими
    for e in touches:
        lid = e["entity_id"] if e.get("entity_type") in ("lead", "leads") else contact_lead(e["entity_id"])
        if lid not in ours:
            continue
        ts = e["created_at"]
        if e["type"] in out_types:
            out_any[lid] = min(out_any.get(lid, ts), ts)
            out_mgr.setdefault(lid, set()).add(dkey(ts))
        else:
            inc_ev.setdefault(lid, set()).add(dkey(ts))
    for lid, days in out_mgr.items():
        cts = [c["id"] for c in ours[lid].get("_embedded", {}).get("contacts", [])]
        prior = had_before("lead", lid, out_types, t_start) or \
            any(had_before("contact", c, out_types, t_start) for c in cts)
        for dk in days:
            ts = day_start(date.fromisoformat(dk))
            if not prior and out_any[lid] >= ts:
                add(ts, lid, "first")
            elif early_at(lid, ts):
                add(ts, lid, "repeat")
    for lid, days in inc_ev.items():
        for dk in days:
            ts = day_start(date.fromisoformat(dk))
            if early_at(lid, ts):
                add(ts, lid, "replied")

    # этапы
    need_hist = {e["entity_id"] for e in rng_s if e["entity_id"] in ours
                 and status_of(e.get("value_after"))[1] in stage_of
                 and status_of(e.get("value_after"))[0] == pid}
    seen = {}
    for lid in need_hist:
        seen[lid] = {status_of(e.get("value_after"))[1]
                     for e in events(["lead_status_changed"], 0, t_start - 1, "lead", [lid])
                     if status_of(e.get("value_after"))[0] == pid}
    for e in rng_s:
        lid, ts = e["entity_id"], e["created_at"]
        if lid not in ours:
            continue
        ap, as_ = status_of(e.get("value_after"))
        bp, bs = status_of(e.get("value_before"))
        if ap != pid:
            continue
        resp = ours[lid].get("responsible_user_id")
        if as_ not in (WON, LOST) and (bs == LOST or bp != pid) and e.get("created_by") and e["created_by"] == resp:
            add(ts, lid, "new")
        if as_ == LOST:
            add(ts, lid, "lost")
        elif bp == pid and bs in early and as_ not in early:
            add(ts, lid, "interest")
        if as_ in stage_of:
            s = seen.setdefault(lid, set())
            if as_ not in s:
                add(ts, lid, stage_of[as_])
                s.add(as_)

    # свод: день → менеджер × база → метрика → [сделки]
    info, days_out = {}, {}
    for dk, per in res.items():
        rows = {}
        for lid, ms in per.items():
            l = ours[lid]
            src = ""
            for f in l.get("custom_fields_values") or []:
                if f.get("field_id") == st["source_fid"]:
                    src = " ".join(str(v.get("value", "")) for v in f.get("values") or [])
            base = "m" if EVENTS_VALUE in norm(src) else "c"
            mgr = users.get(l.get("responsible_user_id"), str(l.get("responsible_user_id"))) \
                .replace(" (деактивирован)", "").strip()
            r = rows.setdefault((mgr, base), {})
            for m in ms:
                r.setdefault(m, []).append(lid)
            info[str(lid)] = [(l.get("name") or "").strip(), l.get("price") or 0]
        days_out[dk] = [{"m": m, "b": b, "v": {k: sorted(v) for k, v in vv.items()}}
                        for (m, b), vv in sorted(rows.items())]
    for i in range((d1 - d0).days + 1):                 # пустые дни тоже храним, чтобы не пересчитывать
        days_out.setdefault((d0 + timedelta(i)).isoformat(), [])
    return days_out, info


# ── шифрование и прошлый срез ─────────────────────────────────────────────────

def _key(password, salt, it):
    from cryptography.hazmat.primitives.kdf.pbkdf2 import PBKDF2HMAC
    from cryptography.hazmat.primitives import hashes
    return PBKDF2HMAC(algorithm=hashes.SHA256(), length=32, salt=salt, iterations=it).derive(password.encode())


def encrypt(obj, password):
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    raw = json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    salt, iv = os.urandom(16), os.urandom(12)
    b64 = lambda b: base64.b64encode(b).decode()
    return {"v": 1, "iter": ENC_ITER, "salt": b64(salt), "iv": b64(iv),
            "ct": b64(AESGCM(_key(password, salt, ENC_ITER)).encrypt(iv, raw, None))}


def decrypt(enc, password):
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    d = lambda s: base64.b64decode(s)
    key = _key(password, d(enc["salt"]), enc["iter"])
    return json.loads(AESGCM(key).decrypt(d(enc["iv"]), d(enc["ct"]), None))


def load_prev(password):
    try:
        r = requests.get(PREV_URL, timeout=30)
        if r.status_code == 404:
            return None
        r.raise_for_status()
        enc = r.json()
        return decrypt(enc, password) if password and "ct" in enc else enc
    except Exception as e:
        print(f"  прошлый срез недоступен ({e.__class__.__name__}: {e}) — считаю всё заново")
        return None


def write_status(ok, msg):
    with open(STATUS_OUT, "w", encoding="utf-8") as fh:
        json.dump({"ok": ok, "at": datetime.now(MSK).strftime("%d.%m.%Y %H:%M"), "message": msg}, fh,
                  ensure_ascii=False)


# ── main ──────────────────────────────────────────────────────────────────────

def load_plan():
    try:
        with open(PLAN_FILE, encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, ValueError) as e:
        print(f"! {PLAN_FILE}: {e}")
        return {}


def workdays(d_from, d_to):
    """Рабочие дни (производственный календарь РФ) с d_from по d_to включительно, ГГГГ-ММ-ДД."""
    load_calendar()
    epoch = date(1970, 1, 1)
    return [(d_from + timedelta(i)).isoformat() for i in range((d_to - d_from).days + 1)
            if build_report._workday((d_from + timedelta(i) - epoch).days)]


# ── план, прогноз, рекомендации ───────────────────────────────────────────────

def month_summary(days, plan, wd, month, upto):
    """Сводка месяца по менеджерам по дням до upto включительно (обычно — вчера)."""
    mgrs = {}
    for dk, rows in days.items():
        if not dk.startswith(month) or dk > upto:
            continue
        for r in rows:
            m = mgrs.setdefault(r["m"], {})
            for k, ids in r["v"].items():
                m[k] = m.get(k, 0) + len(ids)
            m["touches"] = m.get("touches", 0) + len(r["v"].get("first", [])) + len(r["v"].get("repeat", []))
    total_wd = [d for d in wd if d.startswith(month)]
    done_wd = [d for d in total_wd if d <= upto]
    mplan = (plan.get("months") or {}).get(month, {})
    out = {"month": month, "workdays": len(total_wd), "workdays_done": len(done_wd), "managers": {}}
    for m, fact in sorted(mgrs.items()):
        pm = mplan.get(m, {})
        rec = {}
        for k in LABELS:
            f = fact.get(k, 0)
            fc = round(f / len(done_wd) * len(total_wd)) if done_wd else f
            rec[k] = {"fact": f, "forecast": fc, "plan": pm.get(k)}
        out["managers"][m] = rec
    conv = []
    for c in plan.get("conversions", []):
        for m, fact in mgrs.items():
            den = fact.get(c["from"], 0)
            conv.append({"manager": m, "step": f"{LABELS[c['to']]} / {LABELS[c['from']]}",
                         "fact_pct": round(fact.get(c["to"], 0) * 100 / den, 1) if den else None,
                         "plan_pct": c.get("plan")})
    out["conversions"] = conv
    return out


def rule_recs(sm):
    recs = []
    done, tot = sm["workdays_done"], sm["workdays"]
    for m, rec in sm["managers"].items():
        for k, v in rec.items():
            if v["plan"]:
                pct = v["forecast"] * 100 / v["plan"]
                if pct < 90:
                    recs.append(f"{m}: «{LABELS[k]}» — прогноз {v['forecast']} при плане {v['plan']} "
                                f"({pct:.0f}%). Нужно {max(0, v['plan'] - v['fact'])} за {tot - done} раб. дн.")
    for c in sm["conversions"]:
        if c["plan_pct"] and c["fact_pct"] is not None and c["fact_pct"] < c["plan_pct"] * 0.8:
            recs.append(f"{c['manager']}: конверсия «{c['step']}» {c['fact_pct']}% при плане {c['plan_pct']}%.")
    for m, rec in sm["managers"].items():
        t = rec["first"]["fact"] + rec["repeat"]["fact"]
        if t and rec["replied"]["fact"] and rec["interest"]["fact"] == 0:
            recs.append(f"{m}: есть ответы ({rec['replied']['fact']}), но ни одного перехода в интерес — "
                        f"разобрать ответы и сценарий дожима.")
    return recs


def ai_recs(sm):
    key = os.environ.get("ANTHROPIC_API_KEY")
    if not key:
        return None
    prompt = (
        "Ты помогаешь руководителю отдела продаж (outbound, B2B-платформа выплат самозанятым и фрилансерам). "
        "Ниже сводка текущего месяца по менеджерам: факт, план и прогноз по темпу на конец месяца "
        "по метрикам, и конверсии между этапами (факт и план). "
        "Дай 5–8 конкретных рекомендаций руководителю: кто отстаёт и в чём, где узкое место воронки, "
        "что проверить и какие действия предпринять. Пиши по-русски, коротко, каждая рекомендация — "
        "отдельная строка, начинается с имени менеджера или «Команда». Без вступления и выводов. "
        "Опирайся только на цифры из сводки.\n\n"
        + json.dumps({"labels": LABELS, **sm}, ensure_ascii=False))
    try:
        r = requests.post("https://api.anthropic.com/v1/messages", timeout=120, headers={
            "x-api-key": key, "anthropic-version": "2023-06-01", "content-type": "application/json"},
            json={"model": AI_MODEL, "max_tokens": 1200, "messages": [{"role": "user", "content": prompt}]})
        r.raise_for_status()
        text = "".join(b.get("text", "") for b in r.json().get("content", []))
        return [ln.strip(" -•*\t") for ln in text.splitlines() if ln.strip(" -•*\t")]
    except Exception as e:
        print(f"! ИИ-рекомендации не получены ({e.__class__.__name__}: {e}) — беру правила")
        return None


def build(full, from_):
    password = os.environ.get("REPORT_PASSWORD", "")
    now_dt = datetime.now(MSK)
    today = now_dt.date()
    d_from = date.fromisoformat(from_)
    prev = None if full else load_prev(password)
    if prev and (prev.get("from") != from_ or prev.get("v") != VERSION):
        prev = None
    have = set((prev or {}).get("days", {}))
    all_days = [d_from + timedelta(i) for i in range((today - d_from).days + 1)]
    todo = [d for d in all_days if d.isoformat() not in have or (today - d).days < RECALC_DAYS]
    d0 = min(todo)
    print(f"Пересчитываю {d0:%d.%m.%Y}–{today:%d.%m.%Y} (в прошлом срезе дней: {len(have)})")

    st = load_structure()
    inc, out = touch_types()
    print(f"Входящие: {', '.join(inc)}; исходящие: {', '.join(out)}")
    users = load_users()
    days, info = build_range(d0, today, st, inc, out, users, int(now_dt.timestamp()))

    keep = {k: v for k, v in (prev or {}).get("days", {}).items() if k < d0.isoformat()}
    keep.update(days)
    excl = {norm(x) for x in EXCLUDE_MANAGERS}
    keep = {k: [r for r in rows if norm(r["m"]) not in excl] for k, rows in keep.items()}
    leads = dict((prev or {}).get("leads", {}))
    leads.update(info)
    used = {str(i) for rows in keep.values() for r in rows for ids in r["v"].values() for i in ids}

    plan = load_plan()
    month_end = (date(today.year + today.month // 12, today.month % 12 + 1, 1) - timedelta(1))
    wd = workdays(d_from, month_end)
    yday = (today - timedelta(1)).isoformat()
    sm = month_summary(keep, plan, wd, yday[:7], yday)
    recs, src = ai_recs(sm), "ai"
    if recs is None:
        recs, src = rule_recs(sm), "rules"
    print(f"Рекомендации ({src}): {len(recs)}")
    return {
        "v": VERSION, "generated": now_dt.strftime("%d.%m.%Y %H:%M"), "today": today.isoformat(), "from": from_,
        "pipeline": st["pipeline"], "pipeline_id": PIPELINE_ID, "labels": LABELS,
        "stages": st["mapping"], "early": st["early_names"],
        "days": dict(sorted(keep.items())), "leads": {k: v for k, v in leads.items() if k in used},
        "plan": plan, "workdays": wd,
        "recs": {"source": src, "month": sm["month"], "upto": yday, "items": recs},
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--full", action="store_true", help="пересчитать всё с начала, без прошлого среза")
    ap.add_argument("--from", dest="from_", default=FROM, help="ГГГГ-ММ-ДД — с какого дня вести отчёт")
    a = ap.parse_args()

    os.makedirs(OUT_DIR, exist_ok=True)
    password = os.environ.get("REPORT_PASSWORD", "")
    if not password and os.environ.get("REQUIRE_ENCRYPTION") == "1":
        sys.exit("Не задан REPORT_PASSWORD — публикация без шифрования запрещена")
    try:
        data = build(a.full, a.from_)
    except Exception as e:
        traceback.print_exc()
        msg = f"{e.__class__.__name__}: {e}"[:300]
        print(f"! Отчёт Outbound не обновлён: {msg}. Оставляю прошлый срез.")
        try:
            r = requests.get(PREV_URL, timeout=30)
            r.raise_for_status()
            with open(ENC_OUT, "wb") as fh:
                fh.write(r.content)
            write_status(False, f"Последнее обновление не завершилось ({msg}). Показан прошлый срез.")
        except Exception as e2:
            write_status(False, f"Обновление не завершилось ({msg}), прошлый срез недоступен ({e2.__class__.__name__}).")
        return
    if password:
        with open(ENC_OUT, "w", encoding="utf-8") as fh:
            json.dump(encrypt(data, password), fh)
    else:
        with open(os.path.join(OUT_DIR, "data.json"), "w", encoding="utf-8") as fh:
            json.dump(data, fh, ensure_ascii=False)
    write_status(True, "Обновление завершено")
    print(f"Готово: дней {len(data['days'])}, сделок {len(data['leads'])} → {OUT_DIR}")


if __name__ == "__main__":
    main()
