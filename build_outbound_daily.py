#!/usr/bin/env python3
"""
Ежедневный отчёт Outbound по менеджерам → Google-таблица «Отчеты Outbound», лист «За день (<мес> <гг>)».

Одна строка на дату × менеджера × базу. Метрики считаются по журналу событий amoCRM за день (МСК):

  База           поле сделки «Источник»: «Мероприятия» → меро, всё остальное (и пусто) → холод.
  Менеджер       ответственный по сделке.
  Новых          сделки Outbound, созданные в этот день самим ответственным (назначенные кем-то другим не считаются)
                 + сделки, которые ответственный сам вернул в работу из «Отказа» или из другой воронки.
  Первичные      сделки, где в этот день было исходящее сообщение, а раньше исходящих не было ни разу
                 (ни в сделке, ни в её контактах).
  Повторные      сделки с исходящим в этот день, у которых исходящие уже были раньше, и сделка на начало дня
                 стояла на раннем этапе («Холодная база» / «Выход на ЛПР»). Те, с кем идут переговоры, не считаются.
  Ответили       сделки с входящим сообщением в этот день, стоявшие на начало дня на раннем этапе
                 (сюда попадают все ответы: отказы, «давайте позже», «интересно»).
  Проявили инт.  сделки, которые в этот день перешли с раннего этапа на любой этап дальше (кроме «Отказа»).
  Встреча назн., проведена, КП, договор, активация, пополнение, оплата —
                 сделки, которые в этот день ВПЕРВЫЕ попали на этот этап (повторные заходы не считаются).
  Сумма оплаты   бюджет сделок, попавших на этап оплаты.
  Отказы         сделки, перешедшие в «Отказ» (закрыто и не реализовано) в этот день.

Запуск:
  AMO_TOKEN=... SHEET_WEBHOOK=... SHEET_SECRET=... python build_outbound_daily.py            # за вчера
  python build_outbound_daily.py --date 03.12.2026                                         # за дату
  python build_outbound_daily.py --date 01.12.2026 --to 03.12.2026                         # за период
  python build_outbound_daily.py --date 03.12.2026 --dry-run                               # только показать
"""

import argparse
import json
import os
import sys
from datetime import datetime, timedelta, timezone

import requests

from build_report import api, paginate, load_users, norm

PIPELINE_ID = int(os.environ.get("OUTBOUND_PIPELINE_ID") or 10358098)
SOURCE_FIELD = "Источник"
EVENTS_VALUE = "мероприят"                      # значение «Источника», которое считается базой «Мероприятия»
EARLY_STAGES = ["Холодная база", "Выход на ЛПР"]  # ранние этапы: до них — «интерес» ещё не проявлен
# Метрика → ключевое слово в названии этапа. Если подходит несколько этапов — берётся первый по порядку воронки.
STAGE_METRICS = [
    ("meet_set", "назнач"),
    ("meet_done", "проведен"),
    ("kp", "кп"),
    ("contract", "договор"),
    ("activation", "активац"),
    ("topup", "пополн"),
    ("payment", "оплат"),
]
# Какие события считаются перепиской. Типы берутся из /events/types по этим подстрокам.
TOUCH_KINDS = ("chat_message", "mail", "sms")
TOUCH_FALLBACK = (["incoming_chat_message"], ["outgoing_chat_message"])

METRICS = ["new", "first", "repeat", "replied", "interest", "meet_set", "meet_done", "kp", "contract",
           "activation", "topup", "payment", "lost", "pay_sum"]
LABELS = {
    "new": "Заведено новых", "first": "Первичных уникальных", "repeat": "Повторных уникальных",
    "replied": "Ответили", "interest": "Проявили интерес", "meet_set": "Назначили встречу",
    "meet_done": "Провели встречу", "kp": "Отправили КП", "contract": "Отправили договор",
    "activation": "Активация", "topup": "Пополнение", "payment": "Оплата", "lost": "Отказы",
    "pay_sum": "Сумма оплаты",
}
TEXT_METRICS = ["new", "first", "repeat", "replied", "interest", "meet_set", "meet_done", "kp", "lost"]

MSK = timezone(timedelta(hours=3))
LOST, WON = 143, 142


# ── структура воронки ─────────────────────────────────────────────────────────

def load_structure():
    pipe = api(f"/leads/pipelines/{PIPELINE_ID}")
    statuses = sorted(pipe["_embedded"]["statuses"], key=lambda s: s.get("sort", 0))
    print(f"Воронка «{pipe['name']}» ({PIPELINE_ID}): " + " → ".join(s["name"] for s in statuses))

    early = {s["id"] for s in statuses if s.get("type") == 1}           # «Неразобранное»
    for nm in EARLY_STAGES:
        found = [s for s in statuses if norm(s["name"]) == norm(nm)]
        if not found:
            sys.exit(f"В воронке нет этапа «{nm}» — поправьте EARLY_STAGES")
        early.update(s["id"] for s in found)

    stage_of = {}
    for metric, kw in STAGE_METRICS:
        found = [s for s in statuses if kw in norm(s["name"]) and s["id"] not in {LOST, WON} | early]
        if not found and metric == "payment":
            found = [s for s in statuses if s["id"] == WON]
        if not found:
            sys.exit(f"Нет этапа для «{LABELS[metric]}» (ищу «{kw}») — поправьте STAGE_METRICS")
        if len(found) > 1:
            print(f"  ! «{LABELS[metric]}»: подходит несколько этапов "
                  f"({', '.join(s['name'] for s in found)}), беру первый")
        stage_of[found[0]["id"]] = metric
        print(f"  {LABELS[metric]:<18} ← этап «{found[0]['name']}»")

    fields = list(paginate("/leads/custom_fields", {"limit": 250}, "custom_fields"))
    src = [f for f in fields if norm(f["name"]) == norm(SOURCE_FIELD)]
    if not src:
        sys.exit(f"Нет поля сделки «{SOURCE_FIELD}»")
    if len(src) > 1:
        print(f"  ! полей «{SOURCE_FIELD}» несколько ({[f['id'] for f in src]}), беру первое")
    print(f"  Поле «{SOURCE_FIELD}»: id {src[0]['id']}")
    return {"early": early, "stage_of": stage_of, "source_fid": src[0]["id"]}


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
        data = api("/events", params)
        return (data or {}).get("_embedded", {}).get("events", [])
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
    """Было ли хоть одно событие этих типов до начала дня (одна страница, limit=1)."""
    return bool(events(types, 0, t0 - 1, entity, [eid], limit=1, one_page=True))


# ── расчёт одного дня ─────────────────────────────────────────────────────────

def build_day(day, st, inc_types, out_types, users, now):
    t0 = int(datetime(day.year, day.month, day.day, tzinfo=MSK).timestamp())
    t1 = t0 + 86400
    early, stage_of, pid = st["early"], st["stage_of"], PIPELINE_ID

    # смены этапов: с начала дня до текущего момента — чтобы восстановить этап на начало дня
    s_ev = [e for e in events(["lead_status_changed"], t0, now) if e.get("entity_type") in ("lead", "leads")]
    day_s = [e for e in s_ev if e["created_at"] < t1]
    touches = events(inc_types + out_types, t0, t1 - 1)
    created = [l for l in paginate("/leads", [("limit", 250), ("filter[pipeline_id][]", pid),
                                              ("filter[created_at][from]", t0),
                                              ("filter[created_at][to]", t1 - 1)], "leads")]
    print(f"{day:%d.%m.%Y}: смен этапа {len(day_s)}, сообщений {len(touches)}, создано сделок {len(created)}")

    # сообщения в контактах → сделки этих контактов
    c_ids = {e["entity_id"] for e in touches if e.get("entity_type") in ("contact", "contacts")}
    contacts = by_ids("/contacts", "contacts", c_ids, "leads") if c_ids else {}
    lead_ids = {e["entity_id"] for e in day_s} | {l["id"] for l in created} | \
               {e["entity_id"] for e in touches if e.get("entity_type") in ("lead", "leads")}
    for c in contacts.values():
        lead_ids |= {x["id"] for x in c.get("_embedded", {}).get("leads", [])}
    leads = by_ids("/leads", "leads", lead_ids, "contacts")
    for l in created:
        leads.setdefault(l["id"], l)

    in_day_pipe = {e["entity_id"] for e in day_s
                   if pid in (status_of(e.get("value_after"))[0], status_of(e.get("value_before"))[0])}
    ours = {i: l for i, l in leads.items() if l.get("pipeline_id") == pid or i in in_day_pipe}

    def contact_lead(cid):
        ls = [ours[x["id"]] for x in contacts.get(cid, {}).get("_embedded", {}).get("leads", []) if x["id"] in ours]
        if not ls:
            return None
        ls.sort(key=lambda l: (l.get("status_id") not in (WON, LOST), l.get("updated_at", 0)), reverse=True)
        return ls[0]["id"]

    # этап на начало дня
    first_ev = {}
    for e in sorted(s_ev, key=lambda e: e["created_at"]):
        first_ev.setdefault(e["entity_id"], e)

    def early_at_start(lid):
        l = ours[lid]
        if l.get("created_at", 0) >= t0:
            return True
        e = first_ev.get(lid)
        p, s = status_of(e["value_before"]) if e else (l.get("pipeline_id"), l.get("status_id"))
        return p == pid and s in early

    res = {}   # lid → set(metrics)
    add = lambda lid, m: res.setdefault(lid, set()).add(m)

    # новые
    for l in created:
        if l["id"] in ours and l.get("created_by") and l["created_by"] == l.get("responsible_user_id"):
            add(l["id"], "new")
    for e in day_s:
        lid = e["entity_id"]
        if lid not in ours:
            continue
        ap, as_ = status_of(e.get("value_after"))
        bp, bs = status_of(e.get("value_before"))
        if ap == pid and as_ not in (WON, LOST) and (bs == LOST or bp != pid) \
                and e.get("created_by") and e["created_by"] == ours[lid].get("responsible_user_id"):
            add(lid, "new")

    # переписка
    out_day, inc_day = set(), set()
    for e in touches:
        lid = e["entity_id"] if e.get("entity_type") in ("lead", "leads") else contact_lead(e["entity_id"])
        if lid not in ours:
            continue
        if e["type"] in out_types:
            if e.get("created_by"):            # 0 — робот / салесбот
                out_day.add(lid)
        else:
            inc_day.add(lid)
    for lid in out_day:
        cts = [c["id"] for c in ours[lid].get("_embedded", {}).get("contacts", [])]
        before = had_before("lead", lid, out_types, t0) or any(had_before("contact", c, out_types, t0) for c in cts)
        if not before:
            add(lid, "first")
        elif early_at_start(lid):
            add(lid, "repeat")
    for lid in inc_day:
        if early_at_start(lid):
            add(lid, "replied")

    # этапы
    entered = {}
    for e in day_s:
        lid = e["entity_id"]
        if lid not in ours:
            continue
        ap, as_ = status_of(e.get("value_after"))
        bp, bs = status_of(e.get("value_before"))
        if ap != pid:
            continue
        if as_ == LOST:
            add(lid, "lost")
        elif bp == pid and bs in early and as_ not in early:
            add(lid, "interest")
        if as_ in stage_of:
            entered.setdefault(lid, set()).add(as_)
    for lid, sts in entered.items():
        prev = set()
        for e in events(["lead_status_changed"], 0, t0 - 1, "lead", [lid]):
            p, s = status_of(e.get("value_after"))
            if p == pid:
                prev.add(s)
        for s in sts - prev:
            add(lid, stage_of[s])

    # свод по менеджеру × базе
    rows = {}
    for lid, ms in res.items():
        l = ours[lid]
        src = ""
        for f in l.get("custom_fields_values") or []:
            if f.get("field_id") == st["source_fid"]:
                src = " ".join(str(v.get("value", "")) for v in f.get("values") or [])
        base = "меро" if EVENTS_VALUE in norm(src) else "холод"
        mgr = users.get(l.get("responsible_user_id"), str(l.get("responsible_user_id"))) \
            .replace(" (деактивирован)", "").strip()
        r = rows.setdefault((mgr, base), {m: 0 for m in METRICS})
        for m in ms:
            r[m] += 1
        if "payment" in ms:
            r["pay_sum"] += l.get("price") or 0
    return [{"manager": m, "base": b, "values": v} for (m, b), v in sorted(rows.items())]


def text_report(day, rows):
    out = []
    for mgr in sorted({r["manager"] for r in rows}):
        v = {r["base"]: r["values"] for r in rows if r["manager"] == mgr}
        g = lambda b, m: v.get(b, {}).get(m, 0)
        lines = [f"{mgr} — {day:%d.%m.%Y}"]
        lines += [f"{LABELS[m]}: {g('меро', m)} меро, {g('холод', m)} холод" for m in TEXT_METRICS]
        out.append("\n".join(lines))
    return "\n\n".join(out)


def send(day, rows):
    url, secret = os.environ.get("SHEET_WEBHOOK"), os.environ.get("SHEET_SECRET", "")
    if not url:
        print("SHEET_WEBHOOK не задан — в таблицу не пишу")
        return
    r = requests.post(url, json={"secret": secret, "date": f"{day:%d.%m.%Y}", "rows": rows}, timeout=120)
    try:
        ans = r.json()
    except ValueError:
        sys.exit(f"Таблица ответила не JSON ({r.status_code}): {r.text[:300]}")
    if not ans.get("ok"):
        sys.exit(f"Таблица вернула ошибку: {ans}")
    print(f"  → лист «{ans.get('sheet')}»: обновлено {ans.get('updated', 0)}, добавлено {ans.get('added', 0)}")


def parse_date(s):
    return datetime.strptime(s.strip(), "%d.%m.%Y").date()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", help="ДД.ММ.ГГГГ (по умолчанию — вчера по МСК)")
    ap.add_argument("--to", help="ДД.ММ.ГГГГ — конец периода включительно")
    ap.add_argument("--dry-run", action="store_true", help="не писать в таблицу")
    a = ap.parse_args()

    now_dt = datetime.now(MSK)
    d0 = parse_date(a.date) if a.date else (now_dt - timedelta(days=1)).date()
    d1 = parse_date(a.to) if a.to else d0
    if d1 < d0 or d1 >= now_dt.date() + timedelta(days=1):
        sys.exit("Неверный период")

    st = load_structure()
    inc, out = touch_types()
    print(f"Входящие: {', '.join(inc)}; исходящие: {', '.join(out)}")
    users = load_users()
    now = int(now_dt.timestamp())

    day = d0
    while day <= d1:
        rows = build_day(day, st, inc, out, users, now)
        print(text_report(day, rows) or "  активности нет")
        if not a.dry_run and rows:
            send(day, rows)
        day += timedelta(days=1)


if __name__ == "__main__":
    main()
