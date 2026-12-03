/**
 * Приёмник ежедневного отчёта Outbound для таблицы «Отчеты Outbound».
 * Данные присылает build_outbound_daily.py (GitHub Actions) — этот скрипт только записывает строки.
 *
 * Что делает:
 *  • находит лист «За день (<мес> <гг>)» по дате отчёта; если месяца ещё нет — создаёт лист
 *    с той же шапкой и сводную «Итого (<мес> <гг>)» (Менеджер × База, суммы по всем колонкам);
 *  • пишет строку на каждого менеджера × базу. Если строка за эту дату уже есть — перезаписывает
 *    только колонки с метриками (повторный запуск за ту же дату не создаёт дублей);
 *  • имя менеджера и название базы берёт так, как они уже записаны в таблице
 *    («Анна Кушнир» из amo → «Кушнир», «меро» → «Мероприятия ...»).
 *
 * Установка:
 *  1. Таблица «Отчеты Outbound» → Расширения → Apps Script → новый файл, вставить этот код, сохранить.
 *  2. Настройки проекта (шестерёнка) → Свойства скрипта → добавить SECRET = любая длинная строка.
 *  3. Развернуть → Новое развёртывание → «Веб-приложение». Выполнять от имени: «Я». Доступ: «Все».
 *  4. URL вида https://script.google.com/macros/s/.../exec → секрет SHEET_WEBHOOK в GitHub,
 *     строку из п.2 → секрет SHEET_SECRET.
 * После правки кода: Развернуть → Управление развёртываниями → карандаш → Версия: «Новая версия».
 */

var MONTHS = ['янв', 'фев', 'мар', 'апр', 'май', 'июн', 'июл', 'авг', 'сент', 'окт', 'ноя', 'дек'];
var DAY_PREFIX = 'За день';
var TOTAL_PREFIX = 'Итого';

/* Метрика → подстроки шапки (в нижнем регистре). Порядок важен: «сумма оплаты» раньше «оплаты». */
var COLS = [
  ['date', ['дата']],
  ['manager', ['менеджер']],
  ['base', ['база']],
  ['pay_sum', ['сумма']],
  ['new', ['новых']],
  ['first', ['перв']],
  ['repeat', ['повтор']],
  ['replied', ['ответ']],
  ['interest', ['интерес', 'переговор']],
  ['meet_set', ['назнач']],
  ['meet_done', ['проведен']],
  ['kp', ['кп']],
  ['contract', ['договор']],
  ['activation', ['активац']],
  ['topup', ['пополн']],
  ['payment', ['оплат']],
  ['lost', ['отказ']]
];

function doPost(e) {
  var body;
  try { body = JSON.parse(e.postData.contents); } catch (err) { return json_({ ok: false, error: 'bad json' }); }
  var secret = PropertiesService.getScriptProperties().getProperty('SECRET');
  if (!secret || body.secret !== secret) return json_({ ok: false, error: 'secret' });
  var lock = LockService.getScriptLock();
  lock.waitLock(30000);
  try {
    return json_(writeDay_(body.date, body.rows || []));
  } catch (err) {
    return json_({ ok: false, error: String(err) });
  } finally {
    lock.releaseLock();
  }
}

function json_(o) {
  return ContentService.createTextOutput(JSON.stringify(o)).setMimeType(ContentService.MimeType.JSON);
}
function norm_(s) { return String(s || '').toLowerCase().replace(/ё/g, 'е').replace(/\s+/g, ' ').trim(); }

function writeDay_(dateStr, rows) {
  var p = dateStr.split('.');
  var date = new Date(+p[2], +p[1] - 1, +p[0]);
  var suffix = '(' + MONTHS[date.getMonth()] + ' ' + String(date.getFullYear()).slice(2) + ')';
  var ss = SpreadsheetApp.getActive();
  var daySheets = ss.getSheets().filter(function (s) { return s.getName().trim().indexOf(DAY_PREFIX) === 0; });
  var sh = daySheets.filter(function (s) { return s.getName().trim() === DAY_PREFIX + ' ' + suffix; })[0];
  if (!sh) sh = createMonth_(ss, daySheets, suffix);

  var header = sh.getRange(1, 1, 1, sh.getLastColumn()).getDisplayValues()[0];
  var col = mapHeader_(header);
  ['date', 'manager', 'base'].forEach(function (k) { if (!col[k]) throw 'нет колонки ' + k; });

  var names = knownValues_(daySheets.concat([sh]), col.manager);
  var bases = knownValues_(daySheets.concat([sh]), col.base);
  var baseLabel = {
    'меро': bases.filter(function (b) { return norm_(b).indexOf('мероприят') === 0; })[0] || 'Мероприятия',
    'холод': bases.filter(function (b) { return norm_(b).indexOf('холод') === 0; })[0] || 'Холодная база'
  };

  var last = sh.getLastRow();
  var keys = {};
  if (last > 1) {
    var vals = sh.getRange(2, 1, last - 1, sh.getLastColumn()).getDisplayValues();
    vals.forEach(function (r, i) {
      keys[[r[col.date - 1].trim(), norm_(r[col.manager - 1]), norm_(r[col.base - 1])].join('|')] = i + 2;
    });
  }

  var updated = 0, added = 0;
  rows.forEach(function (row) {
    var mgr = managerName_(row.manager, names);
    var base = baseLabel[row.base] || row.base;
    var key = [dateStr, norm_(mgr), norm_(base)].join('|');
    var r = keys[key];
    if (r) { updated++; } else {
      r = sh.getLastRow() + 1; added++; keys[key] = r;
      sh.getRange(r, col.date).setValue(date).setNumberFormat('dd.MM.yyyy');
      sh.getRange(r, col.manager).setValue(mgr);
      sh.getRange(r, col.base).setValue(base);
    }
    Object.keys(col).forEach(function (k) {
      if (k === 'date' || k === 'manager' || k === 'base') return;
      var v = row.values[k];
      sh.getRange(r, col[k]).setValue(v ? v : '');
    });
  });
  return { ok: true, sheet: sh.getName(), updated: updated, added: added };
}

function mapHeader_(header) {
  var col = {};
  header.forEach(function (h, i) {
    var t = norm_(h);
    for (var j = 0; j < COLS.length; j++) {
      var k = COLS[j][0];
      if (col[k]) continue;
      if (COLS[j][1].some(function (w) { return t.indexOf(w) >= 0; })) { col[k] = i + 1; return; }
    }
  });
  return col;
}

function knownValues_(sheets, c) {
  var seen = {}, out = [];
  sheets.forEach(function (s) {
    if (s.getLastRow() < 2) return;
    s.getRange(2, c, s.getLastRow() - 1, 1).getDisplayValues().forEach(function (r) {
      var v = r[0].trim();
      if (v && !seen[norm_(v)]) { seen[norm_(v)] = 1; out.push(v); }
    });
  });
  return out;
}

/* «Анна Кушнир» → «Кушнир», если в таблице менеджер уже записан фамилией. */
function managerName_(amoName, known) {
  var words = norm_(amoName).split(' ');
  for (var i = 0; i < known.length; i++) {
    var k = norm_(known[i]);
    if (k === norm_(amoName) || words.indexOf(k) >= 0 || words.indexOf(k.split(' ')[0]) >= 0) return known[i];
  }
  return amoName;
}

function createMonth_(ss, daySheets, suffix) {
  var tpl = daySheets[daySheets.length - 1];
  var sh = ss.insertSheet(DAY_PREFIX + ' ' + suffix, tpl ? tpl.getIndex() + 1 : ss.getNumSheets());
  var width = tpl ? tpl.getLastColumn() : 17;
  if (tpl) tpl.getRange(1, 1, 1, width).copyTo(sh.getRange(1, 1, 1, width));
  sh.setFrozenRows(1);

  var pv = ss.insertSheet(TOTAL_PREFIX + ' ' + suffix, sh.getIndex());
  var col = mapHeader_(sh.getRange(1, 1, 1, width).getDisplayValues()[0]);
  var pt = pv.getRange('A1').createPivotTable(sh.getRange(1, 1, 2000, width));
  pt.addRowGroup(col.manager);
  pt.addRowGroup(col.base);
  for (var c = 1; c <= width; c++) {
    if (c === col.date || c === col.manager || c === col.base) continue;
    pt.addPivotValue(c, SpreadsheetApp.PivotTableSummarizeFunction.SUM);
  }
  return sh;
}

/* Проверка, что веб-приложение развёрнуто: откройте URL …/exec в браузере. */
function doGet() {
  return json_({ ok: true, sheets: SpreadsheetApp.getActive().getSheets().map(function (s) { return s.getName(); }) });
}
