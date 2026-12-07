#pragma once
/*  Розбір відповіді YASNO «planned-outages» потоком (1.0.20). Без Arduino — той самий код перевіряє
    tests/yasno/run.sh на комп'ютері на справжній відповіді.
    Відповідь: {"1.1":{"today":{"slots":[{"start":0,"end":90,"type":"NotPlanned"},…],"date":"2026-11-18T00:00:00+02:00",
    "status":"ScheduleApplies"},"tomorrow":{…},"updatedOn":"…"},"1.2":{…},…}. Тримаємо лише свою чергу: її об'єкт
    (~0,6 КБ) збираємо в буфер, решту пропускаємо, не зберігаючи; з решти беремо тільки назви черг (YList).
    Черги YASNO міняє (07.12.2026: ДнЕМ — 1.1…18.1, ЦЕК — 1.1…6.2, Київ — 1.1…60.1, ~27 КБ) — тому їх список ніде не
    зашитий.  */
#include <stdint.h>
#include <stddef.h>
#include <string.h>
#include <stdlib.h>
#include <stdio.h>

struct YSlot { int16_t s, e; uint8_t t; };      // хвилини від півночі; t: 0 — світло, 1 — відключення, 2 — можливе відключення
struct YDay {
  bool ok = false;
  uint8_t n = 0;
  YSlot sl[32];
  char date[11] = "";                           // «2026-11-18»
  uint8_t st = 0;                               // 0 — інше, 1 — ScheduleApplies, 2 — WaitingForSchedule, 3 — EmergencyShutdowns
  char stRaw[28] = "";
};
struct YQueue { bool found = false; YDay d[2]; char upd[26] = ""; };   // d[0] — today, d[1] — tomorrow у відповіді

//  Які черги є (1.0.58): «N.M», N = 1…99, M = 1…8 — по біту на підчергу, 100 Б
struct YList {
  uint8_t m[100] = {0};
  static bool parse(const char* q, int& n, int& s) {
    if (q[0] < '1' || q[0] > '9') return false;
    int i = 1;
    n = q[0] - '0';
    if (q[i] >= '0' && q[i] <= '9') n = n * 10 + (q[i++] - '0');
    if (q[i] != '.' || q[i + 1] < '1' || q[i + 1] > '8' || q[i + 2] != 0) return false;
    s = q[i + 1] - '0';
    return true;
  }
  void add(const char* q) { int n, s; if (parse(q, n, s)) m[n] |= (uint8_t)(1 << (s - 1)); }
  bool has(const char* q) const { int n, s; return parse(q, n, s) && (m[n] >> (s - 1) & 1); }
  template <class F> void each(F f) const {                // за зростанням: 1.1, 1.2, 2.1 … 60.1
    for (int n = 1; n < 100; n++) for (int s = 1; s <= 8; s++) if (m[n] >> (s - 1) & 1) f(n, s);
  }
  int count() const { int c = 0; each([&](int, int) { c++; }); return c; }
};

class YasnoStream {
 public:
  void begin(const char* queue) {
    strncpy(want, queue, sizeof want - 1);
    want[sizeof want - 1] = 0;
    depth = 0; inStr = esc = false; keyLen = 0; lastKeyOk = false; pendingKey = false;
    capturing = false; capDepth = 0; capLen = 0; capOverflow = false; got = false; closed = false; bytes = 0;
    list = YList();
  }
  void feed(const uint8_t* b, size_t n) { for (size_t i = 0; i < n; i++) put((char)b[i]); bytes += n; }
  size_t total() const { return bytes; }
  const YList& queues() const { return list; }
  bool complete() const { return closed && list.count() > 0; }   // відповідь дочитано, список черг — повний
  //  true — свою чергу знайдено й розібрано (навіть якщо графіка в ній немає — тоді n = 0)
  bool finish(YQueue& out) {
    out = YQueue();
    if (!got || capOverflow) return false;
    cap[capLen] = 0;
    out.found = true;
    parseDay(cap, capLen, "\"today\"", out.d[0]);
    parseDay(cap, capLen, "\"tomorrow\"", out.d[1]);
    strVal(cap, 0, capLen, "\"updatedOn\"", out.upd, sizeof out.upd);
    return true;
  }

 private:
  char want[8];
  int depth;
  bool inStr, esc;
  char key[12];
  int keyLen;
  bool lastKeyOk, pendingKey;                   // рядок на рівні 1 закінчився; чекаємо «:», щоб знати, що це ключ
  bool capturing, capOverflow, got, closed;     // got — свою чергу зібрано; closed — корінь відповіді закрито
  YList list;
  int capDepth, capLen;
  size_t bytes;
  char cap[2048];

  void capPut(char c) {
    if (capLen < (int)sizeof cap - 1) cap[capLen++] = c;
    else capOverflow = true;
  }
  void put(char c) {
    if (capturing) {
      capPut(c);
      if (inStr) {
        if (esc) esc = false;
        else if (c == '\\') esc = true;
        else if (c == '"') inStr = false;
        return;
      }
      if (c == '"') inStr = true;
      else if (c == '{' || c == '[') capDepth++;
      else if (c == '}' || c == ']') { if (--capDepth == 0) { capturing = false; got = true; } }
      return;
    }
    if (inStr) {
      if (esc) { esc = false; return; }
      if (c == '\\') { esc = true; return; }
      if (c == '"') {
        inStr = false;
        if (depth == 1) { key[keyLen < (int)sizeof key ? keyLen : (int)sizeof key - 1] = 0; pendingKey = true; lastKeyOk = keyLen < (int)sizeof key && !strcmp(key, want); }
        return;
      }
      if (depth == 1 && keyLen < (int)sizeof key) key[keyLen++] = c;
      return;
    }
    if (c == ' ' || c == '\n' || c == '\r' || c == '\t') return;
    if (c == '"') { inStr = true; keyLen = 0; if (depth != 1) pendingKey = false; return; }
    if (pendingKey && c == ':') {                // ключ першого рівня; потрібний — значення збираємо
      pendingKey = false;
      if (keyLen < (int)sizeof key) list.add(key);
      if (lastKeyOk && !got) { capturing = true; capDepth = 0; capLen = 0; }
      return;
    }
    pendingKey = false;
    if (c == '{' || c == '[') depth++;
    else if (c == '}' || c == ']') { if (--depth == 0) closed = true; }
  }

  //  кінець об'єкта чи масиву, що починається в s[i] ('{' або '['), з урахуванням рядків; -1 — немає
  static int closeOf(const char* s, int i, int L) {
    int d = 0;
    bool str = false, e = false;
    for (; i < L; i++) {
      char c = s[i];
      if (str) { if (e) e = false; else if (c == '\\') e = true; else if (c == '"') str = false; continue; }
      if (c == '"') str = true;
      else if (c == '{' || c == '[') d++;
      else if (c == '}' || c == ']') { if (--d == 0) return i; }
    }
    return -1;
  }
  static int findIn(const char* s, int from, int to, const char* k) {
    int kl = strlen(k);
    for (int i = from; i + kl <= to; i++) if (!memcmp(s + i, k, kl)) return i;
    return -1;
  }
  //  позиція першого не-пробілу після «"ключ":»
  static int valAt(const char* s, int from, int to, const char* k) {
    int i = findIn(s, from, to, k);
    if (i < 0) return -1;
    i += strlen(k);
    while (i < to && (s[i] == ' ' || s[i] == ':')) i++;
    return i < to ? i : -1;
  }
  static bool strVal(const char* s, int from, int to, const char* k, char* out, int outN) {
    out[0] = 0;
    int i = valAt(s, from, to, k);
    if (i < 0 || s[i] != '"') return false;
    int o = 0;
    for (i++; i < to && s[i] != '"'; i++) { if (s[i] == '\\') i++; if (o < outN - 1) out[o++] = s[i]; }
    out[o] = 0;
    return true;
  }
  static bool numVal(const char* s, int from, int to, const char* k, long& v) {
    int i = valAt(s, from, to, k);
    if (i < 0) return false;
    char* e = nullptr;
    v = strtol(s + i, &e, 10);
    return e && e != s + i;
  }
  static void parseDay(const char* s, int L, const char* name, YDay& d) {
    d = YDay();
    int i = valAt(s, 0, L, name);
    if (i < 0 || s[i] != '{') return;
    int e = closeOf(s, i, L);
    if (e < 0) return;
    char full[32];
    if (strVal(s, i, e, "\"date\"", full, sizeof full)) { memcpy(d.date, full, 10); d.date[10] = 0; }
    if (strVal(s, i, e, "\"status\"", d.stRaw, sizeof d.stRaw))
      d.st = !strcmp(d.stRaw, "ScheduleApplies") ? 1 : !strcmp(d.stRaw, "WaitingForSchedule") ? 2 : !strcmp(d.stRaw, "EmergencyShutdowns") ? 3 : 0;
    int a = valAt(s, i, e, "\"slots\"");
    if (a >= 0 && s[a] == '[') {
      int ae = closeOf(s, a, e + 1);
      for (int p = a + 1; ae > 0 && p < ae && d.n < 32; p++) {
        if (s[p] != '{') continue;
        int oe = closeOf(s, p, ae);
        if (oe < 0) break;
        long st = -1, en = -1;
        char ty[24];
        if (numVal(s, p, oe, "\"start\"", st) && numVal(s, p, oe, "\"end\"", en) && st >= 0 && en > st && en <= 1440) {
          strVal(s, p, oe, "\"type\"", ty, sizeof ty);
          d.sl[d.n].s = (int16_t)st;
          d.sl[d.n].e = (int16_t)en;
          d.sl[d.n].t = !strcmp(ty, "Definite") ? 1 : !strcmp(ty, "NotPlanned") ? 0 : 2;
          d.n++;
        }
        p = oe;
      }
    }
    d.ok = d.date[0] != 0;
  }
};

/*  Адреса (1.0.58). Власник 07.12.2026 переслав: з кінця листопада ДТЕК у Дніпрі скасував черги — графік у кожного
    будинку свій. YASNO віддає його так: за адресою (місто → вулиця → будинок) — приховану групу будинку «N.M»
    ({"group":17,"subgroup":1}), а графік цієї групи — у тому самому planned-outages (звірено з сайтом YASNO до хвилини).
    Пошук адреси: відповідь [{"id":6,"value":"м. Дніпро"},…] потоком → [[6,"м. Дніпро"],…], не більше MAXN.  */
class YItems {
 public:
  static const int MAXN = 30;
  void begin() {
    len = 0; n = 0; depth = 0; kl = vl = 0; id = 0;
    inStr = esc = isVal = haveId = haveVal = closed = more = false;
    out[len++] = '[';
  }
  void feed(const uint8_t* b, size_t cnt) { for (size_t i = 0; i < cnt; i++) put((char)b[i]); }
  bool done() const { return closed; }          // масив дочитано
  bool truncated() const { return more; }       // знайдено більше, ніж показуємо
  int count() const { return n; }
  const char* json() { out[len] = ']'; out[len + 1] = 0; return out; }

 private:
  char out[2800];
  char key[8], val[160];                        // val — рядок JSON як є (з екрануванням)
  int len, n, depth, kl, vl;
  uint32_t id;
  bool inStr, esc, isVal, haveId, haveVal, closed, more;

  void addItem() {
    char head[16];
    int hl = snprintf(head, sizeof head, "%s[%lu,\"", n ? "," : "", (unsigned long)id);
    if (n >= MAXN || len + hl + vl + 4 >= (int)sizeof out) { more = true; return; }
    memcpy(out + len, head, hl); len += hl;
    memcpy(out + len, val, vl); len += vl;
    out[len++] = '"'; out[len++] = ']';
    n++;
  }
  void strChar(char c) {
    if (depth != 2) return;
    if (!isVal) { if (kl < (int)sizeof key - 1) key[kl++] = c; else kl = sizeof key; return; }
    if (haveVal) return;
    if (vl < (int)sizeof val) val[vl++] = c; else vl = sizeof val + 1;   // задовгий — пропустимо
  }
  bool isKeyName(const char* k) const { int l = (int)strlen(k); return kl == l && !memcmp(key, k, l); }
  void put(char c) {
    if (closed) return;
    if (inStr) {
      if (esc) { esc = false; strChar(c); return; }
      if (c == '\\') { esc = true; strChar(c); return; }
      if (c == '"') {
        inStr = false;
        if (depth == 2 && isVal && isKeyName("value") && vl <= (int)sizeof val) haveVal = true;
        return;
      }
      strChar(c);
      return;
    }
    if (c == '"') {
      inStr = true;
      if (depth == 2) { if (!isVal) kl = 0; else if (isKeyName("value") && !haveVal) vl = 0; }
      return;
    }
    if (c == '[' || c == '{') {
      depth++;
      if (depth == 2) { isVal = false; haveId = haveVal = false; id = 0; kl = vl = 0; }
      return;
    }
    if (c == '}' || c == ']') {
      if (depth == 2 && haveId && haveVal) addItem();
      if (--depth == 0) closed = c == ']';
      return;
    }
    if (depth != 2) return;
    if (c == ':') { isVal = true; return; }
    if (c == ',') { isVal = false; return; }
    if (isVal && c >= '0' && c <= '9' && isKeyName("id")) { id = id * 10 + (uint32_t)(c - '0'); haveId = true; }
  }
};

//  Група будинку з відповіді {"group":17,"subgroup":1} → «17.1»; false — не вона
inline bool yasnoGroup(const char* s, char* q, size_t qn) {
  auto num = [&](const char* k, long& v) {
    const char* p = strstr(s, k);
    if (!p) return false;
    p += strlen(k);
    while (*p == ' ' || *p == ':') p++;
    char* e = nullptr;
    v = strtol(p, &e, 10);
    return e != p;
  };
  long g = 0, sg = 0;
  if (!num("\"group\"", g) || !num("\"subgroup\"", sg) || g < 1 || g > 99 || sg < 1 || sg > 8) return false;
  snprintf(q, qn, "%ld.%ld", g, sg);
  return true;
}
