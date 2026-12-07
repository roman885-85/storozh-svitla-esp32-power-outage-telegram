// Перевірка yasno_core.h: tests/yasno/run.sh [відповідь.json …] — свої випадки й справжні відповіді YASNO
#include "../../firmware/avr-mist/yasno_core.h"
#include <cstdio>
#include <cstdlib>
#include <string>
#include <vector>

static int bad = 0, done = 0;
static void check(bool ok, const std::string& what) { done++; if (!ok) { bad++; printf("ПОМИЛКА: %s\n", what.c_str()); } }
static unsigned seed = 12345;
static YasnoStream ys;                       // великий буфер — не на стеку
static void feed(const char* q, const std::string& b) {
  ys.begin(q);
  size_t i = 0;
  while (i < b.size()) {                     // шматки випадкової довжини 1…700 — як приходить з мережі
    seed = seed * 1103515245 + 12345;
    size_t n = 1 + (seed >> 8) % 700;
    if (i + n > b.size()) n = b.size() - i;
    ys.feed((const uint8_t*)b.data() + i, n);
    i += n;
  }
}
static std::vector<std::string> names(const YList& l) {
  std::vector<std::string> v;
  l.each([&](int n, int s) { v.push_back(std::to_string(n) + "." + std::to_string(s)); });
  return v;
}
static std::string obj(int start) {          // об'єкт черги з одним відключенням, що починається о start
  return "{\"today\":{\"slots\":[{\"start\":" + std::to_string(start) + ",\"end\":1440,\"type\":\"Definite\"}],\"date\":\"2026-12-07T00:00:00+02:00\","
         "\"status\":\"ScheduleApplies\"},\"updatedOn\":\"2026-12-07T10:00:00+00:00\"}";
}

static void own() {
  //  60 черг, як у Києві з грудня 2026: і перша, і остання зчитуються, список повний
  std::string j = "{";
  for (int n = 1; n <= 60; n++) j += std::string(n > 1 ? "," : "") + "\"" + std::to_string(n) + ".1\":" + obj(n);
  j += "}";
  for (const char* q : {"1.1", "13.1", "60.1"}) {
    feed(q, j);
    YQueue y;
    check(ys.finish(y) && y.d[0].n == 1 && y.d[0].sl[0].s == atoi(q), std::string("черга ") + q + " з 60");
    check(ys.complete() && ys.queues().count() == 60, std::string("список з 60 при черзі ") + q);
  }
  auto v = names(ys.queues());
  check(v.front() == "1.1" && v[1] == "2.1" && v.back() == "60.1", "черги за числом: 1.1, 2.1 … 60.1");
  //  без своєї черги (запит лише списку)
  feed("", j);
  YQueue y;
  check(!ys.finish(y) && ys.complete() && ys.queues().count() == 60, "лише список");
  check(ys.queues().has("18.1") && !ys.queues().has("3.2"), "has");
  //  черги, якої більше немає
  feed("3.2", j);
  check(!ys.finish(y) && ys.complete() && !ys.queues().has("3.2"), "черги 3.2 вже немає");
  //  обірвана відповідь — списку не віримо
  feed("1.1", j.substr(0, j.size() / 2));
  check(ys.finish(y) && !ys.complete(), "обірвана відповідь");
  //  не черги — не в списку; вкладені ключі, схожі на чергу, — теж
  feed("2.2", "{\"note\":{\"9.1\":1},\"0.1\":{},\"100.1\":{},\"1.9\":{},\"1.1.1\":{},\"x\":\"5.1\",\"2.2\":" + obj(5) + ",\"6.2\":{}}");
  check(ys.finish(y) && ys.complete(), "своя серед сторонніх ключів");
  check(names(ys.queues()) == std::vector<std::string>({"2.2", "6.2"}), "лише справжні черги");
  int n, s;
  check(YList::parse("18.1", n, s) && n == 18 && s == 1, "parse 18.1");
  for (const char* q : {"", "1", "1.", ".1", "01.1", "1.0", "100.1", "1.1x", "a.1", "1,1"}) check(!YList::parse(q, n, s), std::string("не черга: ") + q);
}

static YItems items;
static std::string find(const std::string& b) {   // пошук адреси: ті самі випадкові шматки
  items.begin();
  size_t i = 0;
  while (i < b.size()) {
    seed = seed * 1103515245 + 12345;
    size_t n = 1 + (seed >> 8) % 40;
    if (i + n > b.size()) n = b.size() - i;
    items.feed((const uint8_t*)b.data() + i, n);
    i += n;
  }
  return items.json();
}
static void addresses() {
  check(find("[{\"id\":4,\"value\":\"м. Верхньодніпровськ\"},{\"id\":6,\"value\":\"м. Дніпро\"}]") == "[[4,\"м. Верхньодніпровськ\"],[6,\"м. Дніпро\"]]" && items.done() && !items.truncated(), "міста");
  check(find("[ {\"value\" : \"с. \\\"Нова\\\" \\\\ {1}\", \"id\" : 7}, {\"id\":8,\"x\":\"zz\",\"value\":\"ok\",\"n\":5} ]") ==
        "[[7,\"с. \\\"Нова\\\" \\\\ {1}\"],[8,\"ok\"]]", "лапки в назві, інший порядок і зайві поля");
  check(find("[]") == "[]" && items.done() && items.count() == 0, "порожньо");
  std::string many = "[";
  for (int i = 1; i <= 80; i++) many += std::string(i > 1 ? "," : "") + "{\"id\":" + std::to_string(90000 + i) + ",\"value\":\"" + std::to_string(i) + "/А ввод 1\"}";
  many += "]";
  find(many);
  check(items.count() == YItems::MAXN && items.truncated() && items.done(), "понад 30 — позначка «є ще»");
  find(many.substr(0, 200));
  check(!items.done(), "обірваний список");
  check(find("[{\"id\":1,\"value\":\"" + std::string(400, 'a') + "\"},{\"id\":2,\"value\":\"b\"}]") == "[[2,\"b\"]]", "задовгу назву пропущено");
  find("{\"type\":\"x\",\"status\":404}");
  check(items.count() == 0 && !items.done(), "помилка замість списку");
  char q[8];
  check(yasnoGroup("{\"group\":17,\"subgroup\":1}", q, sizeof q) && !strcmp(q, "17.1"), "група 17.1");
  check(yasnoGroup("{ \"subgroup\" : 2, \"group\" : 3 }", q, sizeof q) && !strcmp(q, "3.2"), "інший порядок");
  check(!yasnoGroup("{\"status\":404,\"detail\":\"Street 1 not found\"}", q, sizeof q), "помилка — не група");
  check(!yasnoGroup("{\"group\":0,\"subgroup\":1}", q, sizeof q) && !yasnoGroup("{\"subgroup\":1}", q, sizeof q), "без групи");
}

static void file(const char* path) {
  FILE* f = fopen(path, "rb");
  if (!f) { check(false, std::string("немає файлу ") + path); return; }
  std::string b;
  int c;
  while ((c = fgetc(f)) != EOF) b += (char)c;
  fclose(f);
  if (!b.empty() && b[0] == '[') {          // справжня відповідь пошуку адреси
    std::string r = find(b);
    printf("%s: %zu Б → %d у списку%s: %.90s\n", path, b.size(), items.count(), items.truncated() ? " (є ще)" : "", r.c_str());
    check(items.done() && items.count() > 0, "пошук адреси зчитується");
    return;
  }
  feed("", b);
  YList l = ys.queues();
  bool full = ys.complete();
  auto v = names(l);
  printf("%s: %zu Б, черг %zu: %s … %s\n", path, b.size(), v.size(), v.empty() ? "-" : v.front().c_str(), v.empty() ? "-" : v.back().c_str());
  check(full, "список повний");
  for (size_t k = 0; k < v.size(); k++) {
    feed(v[k].c_str(), b);
    YQueue y;
    check(ys.finish(y) && y.d[0].date[0], "черга " + v[k] + " зчитується");
    if (k == 0 || k + 1 == v.size()) {
      printf("  %s", v[k].c_str());
      for (int d = 0; d < 2; d++) {
        printf(" | %s %s(%d) %d:", y.d[d].date, y.d[d].stRaw, y.d[d].st, y.d[d].n);
        for (int i = 0; i < y.d[d].n; i++) printf(" %d-%d/%d", y.d[d].sl[i].s, y.d[d].sl[i].e, y.d[d].sl[i].t);
      }
      printf(" | upd %s\n", y.upd);
    }
  }
}

int main(int argc, char** argv) {
  own();
  addresses();
  for (int i = 1; i < argc; i++) file(argv[i]);
  printf("перевірок %d, помилок %d\n", done, bad);
  return bad ? 1 : 0;
}
