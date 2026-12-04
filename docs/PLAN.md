# План: Hyprland-native мультитул для Path of Exile 2

Статус: черновик v0, 2026-12-04. Опирается на [RESEARCH.md](RESEARCH.md).

---

## 0. Цели и принципы

**Цель.** Открытый аналог PoE2 MultiTool, который нативно работает на Hyprland:
оверлеи поверх fullscreen-игры под Proton, экономика, кампания, карты, trade и
справочник — в одном демоне с несколькими UI-поверхностями.

**Принципы.**
1. Hyprland-first. Используем примитивы композитора (`bind → exec → socket`,
   `sendshortcut`, layer-shell, special workspace, IPC), а не эмулируем Windows.
2. ToS-safe. Только clipboard, `Client.txt`, публичные API. Ноль чтения памяти,
   ноль автоматизации геймплея, один запрос на нажатие.
3. Offline-first. Справочник (моды, базы, уники, маршрут кампании) — локально.
   Сеть — только цены и листинги, с кэшем и rate limiter'ом.
4. Модульный core. Парсер, pricing, log tailer, Hyprland-интеграция — библиотека
   без UI, чтобы фронтенд можно было заменить.
5. Конфиг в файле (`~/.config/poe-overlay/config.toml`), GUI для настроек — опция.
6. Нет телеметрии, нет аккаунтов, нет paid tiers. Лицензия MIT или GPL-3.0.

---

## 1. Позиционирование

| | poe2mt.com | Waystone | PoE2-PriceCheck | **Наш проект** |
|---|---|---|---|---|
| ОС | Windows | Arch + Hyprland | Linux (Hyprland) | Linux, Hyprland-first |
| Оверлей поверх игры | ✅ | ✅ layer-shell | ❌ окно | ✅ layer-shell |
| Экономика-браузер | ✅ | ❌ | ✅ | ✅ |
| Кампания / leveling | ✅ T2 | ❌ | ❌ | ✅ |
| Карты / Atlas | ✅ | danger check | ❌ | ✅ |
| Trade-флоу | частично | ❌ | ❌ | ✅ |
| Справочник / крафт | ✅ | ❌ | ❌ | ✅ |
| Исходники | ❌ | ✅ AGPL | ✅ MIT | ✅ |

Уникальные преимущества именно на Hyprland: инъекция Ctrl+C без uinput/групп,
хоткеи без портала, блюр/тема через `layerrule`, rofi-интеграция, скрытие от OBS.

---

## 2. Архитектура

### 2.1. Общая схема

```
hyprland.conf
  bind = CTRL ALT, D, exec, poe-overlay ipc price-check
  bind = CTRL ALT, X, exec, poe-overlay ipc hide
  bind = CTRL ALT, F, exec, poe-overlay ipc dashboard      # special workspace
  layerrule = blur on, match:namespace poe-overlay
        │
        ▼ (Unix socket, JSON-lines)
┌─────────────────────────────────────────────────────────────────┐
│  daemon (Rust)                                                   │
│                                                                  │
│  hypr ────── IPC socket2 events, activewindow guard, sendshortcut │
│  clipboard ─ wl-paste --watch / wayland-clipboard                │
│  logtail ─── notify(Client.txt) → zone/level/whisper events      │
│  parser ───── item text → Item{kind, base, mods, tiers, ilvl}    │
│  pricing ──── strategy by kind → trade2 | poe.ninja | poe2scout  │
│  ratelimit ── X-Rate-Limit headers, queue, backoff               │
│  cache ────── item-hash → result, TTL                            │
│  data ─────── RePoE/poedb dumps, campaign route, PoB import      │
│  config ───── TOML + league/profile                              │
└───────────────┬─────────────────────┬──────────────────┬─────────┘
                │                     │                  │
     layer-shell panels      dashboard window        rofi / mako
     (top/overlay layer)     (special:poe)           (опционально)
```

Два процесса не нужны: daemon и UI — один процесс Tauri (или daemon + webview
как отдельный дочерний процесс, если уходим от Tauri). CLI `poe-overlay ipc <cmd>`
— тонкий клиент к сокету.

### 2.2. Hyprland-интеграция

| Задача | Механизм | Заметки |
|--------|----------|---------|
| Хоткеи | `bind … exec, poe-overlay ipc <cmd>` | Не требуют портала и разрешений. Конфиг-сниппет в README |
| Проверка «игра в фокусе» | `hyprctl activewindow -j` → `class == steam_app_2694490` | Иначе игнорируем (или toast). Class настраивается (PoE1: `steam_app_238960`) |
| Копировать предмет | `hyprctl dispatch sendshortcut CTRL, C, class:^(steam_app_2694490)$` | Без ydotool/xdotool. Fallback: юзер жмёт Ctrl+C сам (модель PoE2-PriceCheck) |
| Вставить в игру | `hyprctl dispatch sendshortcut CTRL, V, …` | Для regex в поиск и chat-команд; юзер должен открыть поле ввода |
| Оверлей поверх игры | wlr-layer-shell, layer `top`, namespace `poe-overlay` | `layerrule = blur on / xray on / no_anim` |
| Click-through | пустой input region, `keyboard_interactivity = none` | Для текстовых фильтров — `on_demand` (ADR-0007 andre-lund) |
| Дашборд | окно на `special:poe`, `hyprctl togglespecialworkspace poe` | Вызов/скрытие одной клавишей |
| Мониторы | `hyprctl monitors -j`, `cursorpos` | Панель на мониторе курсора |
| События | socket2 (`$XDG_RUNTIME_DIR/hypr/<sig>/.socket2.sock`) | Фокус, workspace, monitor; крейт `hyprland` |
| Скрытие от OBS | `layerrule = no_screen_share on` | Для стримеров |
| Уведомления | mako / dunstify | Асинхронные события: whisper, готовность прайса |

### 2.3. Core (библиотека, без UI)

```
core/
  item/        parser item text (port из EE2, MIT), модификаторы, тиры, CPS/EDPS
  pricing/     trait Pricer { Currency, Gear, Unique, Gem, Map }
               trade2 search+fetch, exchange, poe.ninja exchange/stash, poe2scout
  ratelimit/   парсинг X-Rate-Limit-*, очередь, backoff, бюджет на аккаунт
  cache/       item-hash → result, TTL, персистентность в ~/.cache
  logtail/     Client.txt: zone enter/exit, level, class, whispers, deaths
  hypr/        IPC, activewindow, sendshortcut, monitors, socket2
  clipboard/   watcher (wl-paste --watch или wayland-clipboard)
  regex/       builder для waystones / tablets / relics / vendor
  pob/         импорт PoB export code → gems, tree, gear
  data/        RePoE/poedb дампы, campaign route, atlas tree (JSON, версионировано)
  config/      TOML, профили (league, account, build, hazard list)
```

Тесты — golden-подход Waystone: буферы-образцы → ожидаемый parse + query JSON.
Это защищает от патчей игры и изменений API.

### 2.4. UI-поверхности

| Поверхность | Где | Что | Фокус |
|-------------|-----|-----|-------|
| **Price panel** | layer-shell `top`, у курсора или в углу | Заголовок предмета, моды с тирами, цена/медиана, число листингов, источник, узкие/широкие фильтры | click-through; `on_demand` для min/max |
| **Map HUD** | layer-shell, полоса сверху | Waystone-моды, rarity, pack size, механики, предупреждения под профиль | click-through |
| **Campaign step** | layer-shell, угол | Текущая зона, шаг маршрута, гемы к покупке, таймер акта | click-through |
| **Whisper toast** | layer-shell / mako / rofi | Кто, что, цена, stash; действия invite/tradewith/kick | клавиатура |
| **Dashboard** | окно на `special:poe` | Economy-браузер, настройки, планировщики, справочник, PoB | полноценный |
| **rofi** | внешний | Regex-пикер, поиск по справочнику, trade-действия | тема юзера |

### 2.5. Стек: варианты и рекомендация

| Вариант | Плюсы | Минусы | Вердикт |
|---------|-------|--------|---------|
| **A. Rust + Tauri 2 + gtk-layer-shell** | Богатый UI (таблицы, sparklines, деревья) на web-стеке; три PoE2-проекта доказали механизм на Wayland (andre-lund, ExileWatch, Meliodas8); единый бинарник | Webview ~100 МБ RAM; layer-shell на Linux — через gtk3-layer-shell и ручную привязку GtkWindow | **Рекомендуется** для мультитула |
| B. Rust + QuickShell (QML) | Очень Hyprland-идиоматично; лёгкий; layer-shell из коробки; юзер уже может иметь quickshell | QML-ниша; логика на JS/Python или sidecar; дистрибуция зависит от пакета | Хорош, если scope — только оверлеи |
| C. Rust + iced/egui + smithay-client-toolkit | Чистый Rust, лёгкий, без webview | Дашборд с таблицами/графами/деревьями — много ручной работы | Для MVP-оверлея, не для мультитула |
| D. Python + GTK4 (как Waystone) | Быстро стартовать | AGPL-наследие, Python-рантайм, два языка | Не рекомендуем |

**Рекомендация: A.** `core` — чистая Rust-библиотека (можно тестировать без UI),
`app` — Tauri 2 с web-фронтом (Svelte/React/Vue — на вкус). Layer-shell-панели и
dashboard — разные окна одного приложения. Если later понадобится lite-режим,
`core` переиспользуется с iced-оверлеем.

### 2.6. Дистрибуция

- GitHub Releases: бинарник + systemd user unit (autostart) — универсально.
- AUR: `poe-overlay` / `-git` PKGBUILD (как PoE2-PriceCheck).
- Nix flake (как hypr-exiled) — для NixOS.
- README: сниппет для `hyprland.conf` (binds, layerrule, windowrule для игры).

---

## 3. Функционал по фазам

Каждая фича: **триггер → источник → результат**.

### Phase 0 — MVP: price check на Hyprland (v0.1)

Цель: доказать основной цикл «hotkey → sendshortcut → clipboard → parse → price → layer-shell».

| Фича | Триггер | Источник | Результат |
|------|---------|----------|-----------|
| Daemon + IPC | `bind … exec` | сокет | JSON-lines команды: `price-check`, `hide`, `dashboard`, `status` |
| Focus guard | любой hotkey | `hyprctl activewindow` | Если игра не в фокусе — ничего не делать |
| Item capture | hotkey | `sendshortcut Ctrl+C` → clipboard watcher | Текст предмета, debounce ~50 мс, хэш для отслеживания изменения |
| Parser | capture | EE2 parser (MIT, port) | `Item{kind, name, base, rarity, mods[], tiers, ilvl, quality, cps/edps}` |
| Price panel | после parse | layer-shell | Панель: заголовок, моды, цена, медиана, листинги, источник, badge |
| Pricing: gear | rare/unique | `trade2/search` + `fetch` | Стат-фильтры с допуском; narrow/wide режимы; отбрасывание выбросов |
| Pricing: bulk | currency/fragments/essences/runes/gems | poe.ninja exchange → `trade2/exchange` fallback | Цена за единицу, стоимость стака, тренд |
| Rate limiter | каждый запрос | `X-Rate-Limit-*` | Очередь, backoff, индикатор в панели |
| Cache | каждый прайс | item-hash | TTL 60 с для currency, 5 мин для gear; персистентность |
| Panic hide | `Esc` / hotkey | — | Гарантированное скрытие панели |
| Config | — | TOML | league, realm, class окна, позиции панелей, горячие клавиши, прозрачность |
| Install | — | — | AUR, flake, release, systemd user unit, сниппет hyprland.conf |

Выход: рабочий прайс-чек на Hyprland без единого разрешения/sudo/портала.

### Phase 1 — Economy и lookup (v0.2)

| Фича | Триггер | Источник | Результат |
|------|---------|----------|-----------|
| Economy browser | hotkey → `special:poe` | poe.ninja exchange + stash | Все категории, поиск, сортировка, sparklines, favorites, auto-refresh, переключатель лиги. Discovery лиг/категорий как в PoE2-PriceCheck (MIT) |
| Currency lookup | hotkey на валюте | poe.ninja / poe2scout | Курсы к ex/div, стоимость стака, тренд 7 дн |
| Price sheet | hotkey | poe.ninja | Компактный список популярного без копирования: руны, гемы, эссенции, фрагменты |
| Waystone danger check | hotkey на Waystone | локальный ruleset | Safe / Caution / Dangerous / Deadly + конкретные моды; правила редактируемые под билд |
| Waystone pairing | там же | data | Какой tablet / Atlas Master подходит |
| Trade link | кнопка в панели | `trade2/search` id | URL в буфер / открыть в браузере |
| Item info (без прайса) | отдельный hotkey | только локальные данные | Мгновенный тултип: моды, тиры, база, CPS/EDPS, сравнение с надетым — без запроса к API, нулевая квота |
| Currency flipping | режим economy browser | poe.ninja ratios | Спреды между парами exchange, ликвидность, потенциальная прибыль |
| Regex builder + presets | hotkey → rofi | data, конфиг | Waystones / tablets / relics / vendor: чекбоксы → regex → буфер; опция «вставить в игру»; сохранённые пресеты одним hotkey |

### Phase 2 — Кампания и leveling (v0.3)

| Фича | Триггер | Источник | Результат |
|------|---------|----------|-----------|
| Log tailer | autostart | `Client.txt` (notify) | События: вход/выход зоны, уровень, класс, диалоги NPC |
| Campaign overlay | авто по зоне | bundled route data | Шаг маршрута для текущей зоны, авто-переход, ручной шаг назад/вперёд |
| PoB import | вставка кода | PoB export | Гемы к покупке по актам, порядок пассивок, гир-чеклист; скрытие гемов, недоступных до текущего акта |
| Quest passives tracker | слой на campaign | data | Чек-лист постоянных наград: Spirit, пассивы, резисты, атрибуты |
| Act / zone timers | log | зоны | Время акта, время зоны, deaths; speedrun-режим с историей |
| XP/hour | log | level events | XP/ч, время до следующего уровня (как PoE2 Oracle) |

### Phase 3 — Endgame и карты (v0.4)

| Фича | Триггер | Источник | Результат |
|------|---------|----------|-----------|
| Map run tracker | log | zone in/out | История раннов: длительность, смерти, механики; последние 5 карточек |
| Map HUD | вход в карту | `Client.txt` + локальные данные | Полоса: моды waystone, rarity, pack size, механики, таймеры |
| Profile-aware warnings | вход в карту | poe.ninja build / PoB профиль | Моды из hazard-каталога билда подсвечиваются до входа |
| Quick upgrade search | hotkey на предмете / dashboard | профиль (PoB / poe.ninja) + `trade2` | Сравнение с надетым: upgrade / downgrade / sidegrade (ExileLens-паттерн); поиск апгрейдов на рынке с бюджетом и фильтрами под билд |
| Atlas tree viewer | dashboard | static data | Просмотр дерева атласа и мастеров |
| Stash / inventory value | hotkey | stash API (POESESSID) **или** OCR | Стоимость вкладки/инвентаря по poe.ninja; выбор метода — отдельно |
| Ritual / reward OCR | hotkey | `grim` + CV | Экспериментально: цены рядом с наградами (Waystone-подход) |

### Phase 4 — Trade-флоу (v0.5)

| Фича | Триггер | Источник | Результат |
|------|---------|----------|-----------|
| Whisper monitor | фон | `Client.txt` regex | Toast: игрок, предмет, цена, stash, online/AFK |
| Quick actions | выбор в toast/rofi | `sendshortcut` chat-команд | `/invite`, `/tradewith`, `/kick`, `@thanks` — **одна команда на нажатие** |
| Merchant repricing | hotkey в merchant tab | OCR/UI | Снизить цену на N % и вставить (poemarcut-паттерн) |
| Merchant history | dashboard | `trade2/history` + сессия | Локальная searchable история сделок, суммы, графики (XileHUD-паттерн) |
| Bulk exchange helper | dashboard | poe.ninja ratios | Калькулятор соотношений для exchange |

### Phase 5 — Справочник и крафт (v0.6)

| Фича | Триггер | Источник | Результат |
|------|---------|----------|-----------|
| Mod database | dashboard / hotkey | poedb/RePoE dump | Все тиры по базе, фильтры, whittling helper (какой аффикс уйдёт) |
| Crafting currency helper | hotkey на эссенции/омене | data | Что делает, где применяется, список с фильтрами |
| Item DB | dashboard | data | Базы и уники с фильтрами (evasion/ES/armor, max), drop sources |
| Instilling / Annoint calc | dashboard | data | Калькулятор масел и distilled emotions |
| Crafting simulator | dashboard | data | Симуляция шагов и EV: essences, omens, whittling, recombination |
| Character planner | dashboard | data | Гемы с уровнями, атлас-пассивы, keystones, анointments, глассарий |
| Passive skill tree viewer | dashboard | data | Полное дерево с поиском; оверлей прогрессии из PoB-импорта |
| Class / Ascendancy picker | hotkey → layer-shell панель | data | Выбор класса и асценденции со ссылками на гайды (аналог `Shift+K`); обычная панель, не радиальное меню |
| Mechanic guides | dashboard | static data | Шпаргалки по механикам: Well of Souls, Sekhema Trial (планировщик комнат и реликвий), Expedition, Breach / Delirium / Ritual / Abyss / Temple |
| Gamble / vendor reference | dashboard / rofi | data | Gwennen / Tujen / Rog / Dylan: что искать, какие regex, ожидаемая ценность |
| Fuzzy search | rofi / dashboard | всё локальное | Один поиск по базам, уникам, модам, гемам, гайдам |
| Favourites / custom tiles | dashboard | конфиг | Закладки + свои ссылки/тайлы (минимальный аналог Customize UI — без режимов дашборда) |

### Cross-cutting

- **i18n**: RU/EN с самого начала; парсер — только EN-текст предмета (игра
  копирует по-английски на любом языке клиента — проверить).
- **Тема**: CSS-переменные + импорт акцента Hyprland из `hyprctl getoption`.
- **Логи**: `~/.local/state/poe-overlay/log`, уровень из конфига.
- **Обновления**: уведомление о новой версии, без авто-обновления.
- **Онбординг**: first-run мастер (путь к Client.txt, лига, сниппет для
  hyprland.conf) и контекстные подсказки по hotkey (аналог MultiTool Tips).
- **Тесты**: golden clipboard samples, моки trade2/poe.ninja, интеграционный тест
  `sendshortcut → clipboard` за флагом `--hypr`.

---

## 4. Что не делаем

Решено исключить из scope:

- ❌ **Service Board** — централизованная community-платформа с бэкендом и
  модерацией, а не функционал оверлея. Замена — тайлы-ссылки на внешние ресурсы.
- ❌ **Whiteboard / in-game notes** (notepad, sticky notes, доска заметок поверх
  игры — есть в Reliquary и Exile-UI) — не относится к игре, раздувает UI-scope,
  на Hyprland полно отдельных решений (obsidian, rofi-заметки, sticky-notes).
- ❌ **Heatmap в дереве талантов** (PoE Ninja Heatmap Overlay) — нагруженная
  визуализация поверх passive tree; ROI низкий относительно сложности рендера
  дерева. Данные poe.ninja builds при этом используются для profile-aware
  предупреждений (Phase 3) без визуализации.
- ❌ Чтение памяти процесса (POE2Radar-стиль) — бан-риск, против принципов.
- ❌ Автоматизация геймплея: auto-loot, авто-принятие трейдов, авто-ответы без
  подтверждения, макросы на несколько действий.
- ❌ Бандлинг ассетов GGG (иконки, арт) — только ссылки на CDN.
- ❌ Paid tiers, аккаунты, телеметрия.
- ❌ Electron/X11-оверлей — архитектурно мёртвый путь на Wayland.
- ❌ Поддержка Windows/macOS в первом релизе — scope creep; core-библиотека
  остаётся переносимой.
- ❌ **Community-фичи poe2mt.com**: Community Crafts, Speedrun Leaderboard
  (глобальный), Streamers, Guides (хостинг контента), Vouchers, MTX, Upgrade.
  Замена — тайлы-ссылки + локальный speedrun-таймер.

### 4.1. Backlog — под вопросом, не первый приоритет

Не входит в фазы v0.1–v0.6; возвращаемся после v1.0, если будет запрос:

- ⏸️ **Selection Wheel** (радиальное меню быстрого доступа). Удобно, но все
  функции и так доступны по hotkey; на Hyprland роль колеса частично закрывает
  rofi. Не блокирует ничего.
- ⏸️ **Customize UI** (режимы дашборда Artwork / Icons / Compact). Custom tiles
  и favourites остаются (Phase 5), визуальные режимы — нет.
- ⚠️ **Scroll Click** (поведение scroll-click для инвентаря, например Ctrl+Scroll
  для листания сташа). На Windows это mouse-hook. На Hyprland реализуемо через
  `bind = CTRL, mouse_down, exec, …` + `sendshortcut`, но это уже макро —
  возвращаться только после обсуждения ToS-риска.

---

## 5. Открытые вопросы — проверить первым спайком

До написания основного кода — 1–2 дня экспериментов на реальной машине:

1. **`sendshortcut` в Proton.** Работает ли
   `hyprctl dispatch sendshortcut CTRL, C, class:^(steam_app_2694490)$` для игры
   под XWayland? Под `PROTON_ENABLE_WAYLAND=1`? Появляется ли текст в буфере?
2. **Layer-shell над fullscreen.** Рендерится ли слой `top` над игрой в реальном
   fullscreen и в borderless? Нужен ли слой `overlay`?
3. **Фокус.** Крадёт ли layer-панель с `keyboard_interactivity = on_demand` фокус
   у игры при показе? (Проблема APT #1137.)
4. **Тайминг буфера.** Через сколько мс после инъекции появляется контент?
  Нужен ли sleep или достаточно watcher'а.
5. **Мультимонитор.** На каком output показывать панель — монитор курсора
  (`cursorpos` + `monitors -j`) или игры.
6. **`Client.txt` под Proton.** Тот же формат и путь? Inotify-события приходят?
7. **Клавиатура в чат.** Для trade-действий: достаточно ли `sendshortcut` для
   `/invite …` или нужно `wtype`/`ydotool` для не-ASCII.
8. **Rate limits на практике.** Реальные лимиты trade2 для анонима и с POESESSID,
   чтобы настроить очередь.

Результаты спайка — в `docs/SPIKE.md`, оттуда корректируется Phase 0.

---

## 6. Риски и митигация

| Риск | Вероятность | Митигация |
|------|-------------|-----------|
| GGG меняет формат item text / trade2 payload | средняя, каждый патч | Golden-тесты, версионированные дампы данных, быстрый патч-релиз |
| Hyprland меняет IPC/socket | низкая | Крейт `hyprland-rs`, fallback на `hyprctl` CLI |
| Proton-обновление ломает clipboard/sendshortcut | средняя | Fallback «юзер жмёт Ctrl+C сам» (модель PoE2-PriceCheck) |
| Rate limit / IP-ban | средняя | Кэш, poe.ninja первым для commodities, честный `User-Agent` с контактом, backoff |
| Layer-shell панель мешает игре | низкая | Panic hide, click-through, настраиваемая позиция/прозрачность |
| Scope creep (34 фичи poe2mt) | высокая | Жёсткие фазы; Phase 0 — только прайс-чек |
| Лицензионная несовместимость | низкая | EE2 (MIT) — можно портить; XileHUD (GPL) — только behavioral reference; Waystone (AGPL) — не копировать код |

---

## 7. Milestones

| Версия | Содержание | Критерий готовности |
|--------|------------|---------------------|
| **v0.1** | Phase 0 | Прайс-чек rare/unique/currency по hotkey на Hyprland из AUR-пакета |
| **v0.2** | Phase 1 | Economy-браузер на special workspace, waystone danger check, regex builder |
| **v0.3** | Phase 2 | Campaign overlay с PoB-импортом и авто-переходом по зонам |
| **v0.4** | Phase 3 | Map HUD + run tracker + profile-aware warnings |
| **v0.5** | Phase 4 | Whisper → одна клавиша → invite/tradewith |
| **v0.6** | Phase 5 | Справочник, mod DB, crafting helper, fuzzy search |
| **v1.0** | — | Стабильность на патче, i18n, документация, релиз |

Первый следующий шаг — **спайк** (раздел 5) и решение по стеку (раздел 2.5).

---

## Приложение A. Покрытие функционала poe2mt.com

Сверка 25 секций feature index и инструментов дашборда с фазами плана.
Легенда: ✅ покрыто · ⚠️ частично / экспериментально · ⏸️ backlog, не первый приоритет · ❌ осознанно вне scope.

### A.1. Feature index

| # | poe2mt.com | Тир | Статус | Где в плане |
|---|-----------|-----|--------|-------------|
| 01 | Price Checker | Free | ✅ | Phase 0 |
| 02 | Item Info Overlay | Free | ✅ | Phase 1 «Item info без прайса» + Phase 5 Mod database |
| 03 | Economy Overlay | T1 | ✅ | Phase 1 Economy browser |
| 04 | Rune Rewards Overlay | Free | ⚠️ | Цены рун — Phase 1 Price sheet; бейджи поверх списка лута — Phase 3 Ritual/reward OCR (экспериментально) |
| 05 | Class Ascendancy Picker | Free | ✅ | Phase 5 Class / Ascendancy picker |
| 06 | Campaign Overlay | T2 | ✅ | Phase 2 |
| 07 | PoE Ninja Heatmap Overlay | T2 | ❌ | Исключено: heatmap в дереве талантов (раздел 4). Данные poe.ninja builds используются без визуализации в Phase 3 |
| 08 | Selection Wheel Overlay | Free | ⏸️ | Backlog (раздел 4.1): все функции и так по hotkey, rofi частично закрывает роль колеса |
| 09 | Instilling Calculator Overlay | Free | ✅ | Phase 5 Instilling / Annoint calc |
| 10 | Crafting Simulator | T2 | ✅ | Phase 5 Crafting simulator |
| 11 | Well of Souls Overlay | T1 | ✅ | Phase 5 Mechanic guides |
| 12 | Stash Overlay | Free | ⚠️ | Phase 3 Stash / inventory value; формулировка на сайте расплывчата («useful stash information while trading») — уточнить по скриншотам приложения |
| 13 | Currency Flipping Overlay | Free | ✅ | Phase 1 Currency flipping + Phase 4 Bulk exchange helper |
| 14 | Inventory Value Overlay | Free | ✅ | Phase 3 |
| 15 | Regex Overlay | Free | ✅ | Phase 1 Regex presets |
| 16 | Regex Building Feature | Free | ✅ | Phase 1 Regex builder |
| 17 | Service Board | Free | ❌ | Исключено (раздел 4): централизованный бэкенд и модерация, не функционал оверлея |
| 18 | Ritual Loot Overlay | T2 | ✅ | Phase 3 Ritual / reward OCR (экспериментально) |
| 19 | Quick Upgrade Overlay | T3 | ✅ | Phase 3 Quick upgrade search |
| 20 | Scroll Click Feature | Free | ⏸️ | Backlog (раздел 4.1): mouse-hook на Windows; на Hyprland — макро через bind + sendshortcut, под вопросом по ToS |
| 21 | Add Item Trade Link | Free | ✅ | Phase 1 Trade link |
| 22 | Favourites | Free | ✅ | Phase 5 Favourites / custom tiles |
| 23 | GGG Build Planner | Free | ✅ | Тайл-ссылка на официальный сайт (Phase 5 custom tiles) |
| 24 | MultiTool Tips | Free | ✅ | Cross-cutting Онбординг |
| 25 | Customize UI | Free | ⚠️ | Custom tiles и тема — Phase 5 / Cross-cutting; режимы дашборда Artwork / Icons / Compact — backlog (раздел 4.1) |

Итог: **18 ✅ / 5 ⚠️ / 2 ❌** из 25 (⏸️ backlog учтён в ⚠️). Исключены по решению:
Heatmap (07), Service Board (17). Все Premium-тиры, кроме Heatmap (T2), покрыты.

### A.2. Инструменты дашборда и навигации

| Инструмент | Статус | Где в плане |
|-----------|--------|-------------|
| Atlas Skill Tree (Breach / Delirium / Ritual / Expedition / Abyss / Temple / Genesis Tree / Atlas Masters) | ✅ | Phase 3 Atlas tree viewer + Phase 5 Mechanic guides |
| Passive Skill Tree | ✅ | Phase 5 Passive skill tree viewer |
| Build Planner (GGG) | ✅ | Тайл-ссылка |
| Economy | ✅ | Phase 1 |
| Expedition | ✅ | Phase 5 Mechanic guides |
| Sekhemas Trial | ✅ | Phase 5 Mechanic guides (планировщик комнат и реликвий) |
| Gamble (Gwennen и др.) | ✅ | Phase 5 Gamble / vendor reference |
| Crafting / Gear / Classes / Tablets / Waystones / Regex / Builds / PoB | ✅ | Phase 5 справочник + Phase 1 regex/waystone + Phase 2 PoB import |
| Farming strategies / Alternative Leveling / Research / Official GGG Sites / Useful Links | ⚠️ | Тайлы-ссылки через custom tiles; хостинг гайдов — вне scope |
| Speedrun Leaderboard | ⚠️ | Локальный таймер и история — Phase 2; глобальный лидерборд — бэкенд |
| Community Crafts / Streamers / Vouchers / Service Board / MTX / Upgrade | ❌ | Community-платформа, бэкенд, промо или Patreon — вне scope |

### A.3. Что добавлено сверх оригинала

Функционал, которого в poe2mt.com нет, но который дают Linux-референсы:
- Trade whisper monitor → одна клавиша → invite/tradewith (hypr-exiled).
- Merchant history через `trade2/history` (XileHUD).
- Whittling helper и тиры модов (XileHUD).
- XP/hour трекер (PoE2 Oracle).
- Unique scan по скриншоту (Waystone) — экспериментально.
- Hidden from OBS через `layerrule no_screen_share`.
- rofi-интеграция и тема Hyprland.
