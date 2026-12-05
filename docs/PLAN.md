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
   **Решение мейнтейнера:** режим `copy_mode = "send_shortcut"` (синтетический
   `sendshortcut CTRL, C` по хоткею) сохраняется как opt-in ради проверки цены одной
   комбинацией. Это осознанно принятый риск серой зоны ToS (см. RESEARCH.md §6), а не
   подтверждённое разрешение GGG: синтез ввода здесь — только копирование описания
   предмета, без игровых действий (так же делают Awakened PoE Trade / Exiled Exchange 2).
   Известное ограничение: Wayland не сообщает источник selection, поэтому менеджер буфера,
   переопубликовавший старый предмет в окне ожидания, может подменить результат.
   По умолчанию — `copy_mode = "manual"` без синтетического ввода.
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
  layerrule = no_anim on, match:namespace poe-overlay
        │
        ▼ (Unix socket, JSON-lines)
┌─────────────────────────────────────────────────────────────────┐
│  poe-overlay daemon (headless Rust, без GTK)                    │
│                                                                  │
│  hypr ────── IPC / activewindow guard / monitors / sendshortcut │
│  clipboard ─ wl-paste watcher + freshness/hash                  │
│  logtail ─── notify(Client.txt) → zone/level/whisper events      │
│  parser ───── item text → Item{kind, base, mods, tiers, ilvl}    │
│  pricing ──── strategy by kind → trade2 | poe.ninja | poe2scout  │
│  ratelimit ── X-Rate-Limit headers, queue, backoff               │
│  cache ────── item-hash → result, TTL (~/.cache)                 │
│  data ─────── RePoE/poedb dumps, campaign route, PoB import      │
│  config ───── TOML + league/profile                              │
└───────────────┬─────────────────────┬──────────────────┬─────────┘
                │ (UI IPC socket)     │ (spawn on demand)│
   poe-overlay-ui (GTK4 +             dashboard (GTK4,    rofi / mako
   gtk4-layer-shell, layer OVERLAY)   special:poe, exit   (опционально)
                                      on close)
```

**Разделение процессов (в одном Cargo workspace / пакете):**
- `poe-overlay` — headless-демон (без GTK/Wayland-линковки: ~5–10 МБ RAM, краш UI не роняет rate limiter, кэш и `Client.txt` tailer) + тонкий CLI-клиент `poe-overlay ipc <cmd>`.
- `poe-overlay-ui` — лёгкий процесс оверлеев на **GTK4 + `gtk4-layer-shell`**, держится прогретым на время игровой сессии и автоматически перезапускается демоном при падении.
- Дашборд (`special:poe`, Phase 1+) — отдельный GTK4-процесс, запускаемый по хоткею и **полностью завершающийся при закрытии** (гарантированный возврат RAM/GPU-ресурсов ОС).

### 2.2. Hyprland-интеграция

| Задача | Механизм | Заметки |
|--------|----------|---------|
| Хоткеи | `bind … exec, poe-overlay ipc <cmd>` | Не требуют портала и разрешений. Конфиг-сниппет в README |
| Проверка «игра в фокусе» | `hyprctl activewindow -j` → `class == steam_app_2694490` | Иначе игнорируем (или toast). Class настраивается (PoE1: `steam_app_238960`) |
| Копировать предмет | `hyprctl dispatch sendshortcut CTRL, C, class:^(steam_app_2694490)$` | Без ydotool/xdotool. Fallback: юзер жмёт Ctrl+C сам (модель PoE2-PriceCheck) |
| Вставить в игру | `hyprctl dispatch sendshortcut CTRL, V, …` | Для regex в поиск и chat-команд; юзер должен открыть поле ввода |
| Оверлей поверх игры | `wlr-layer-shell`, слой **`overlay`**, namespace `poe-overlay` | Слой `overlay` стабильно работает поверх настоящего fullscreen; при скрытии поверхность **реально unmap'ится**, чтобы не блокировать *solitary* (direct scanout / tearing). Для MVP без `blur` и анимаций (`no_anim on`) |
| Click-through и фокус | пустой `GdkSurface::set_input_region` до показа, `keyboard_interactivity = NONE` | `NONE` гарантированно не крадёт фокус и не отпускает зажатую кнопку мыши при маппинге (риск `ON_DEMAND` в Hyprland 0.56). Кнопки без ввода текста — `NONE` + `input_region` только на кнопках; `ON_DEMAND` — только явным действием |
| Дашборд | отдельный GTK4-процесс на `special:poe`, `hyprctl togglespecialworkspace poe` | Вызов по клавише, завершение процесса при закрытии |
| Мониторы и позиция | `hyprctl monitors -j` + `cursorpos` → логические пиксели → `GdkMonitor::connector()` + `set_monitor()` до показа | Якоря `TOP \| LEFT`, `exclusive_zone = -1`, clamping по логическим границам выхода (учёт дробного scale, например 125% и отрицательных `y`), без переезда за мышью после показа |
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
| **Price panel** | layer-shell `overlay`, у курсора (логич. px) | Заголовок предмета, моды с тирами, цена/медиана, число листингов, источник, узкие/широкие фильтры | `NONE` + пустой `input_region` (или только на кнопках); `ON_DEMAND` по явному хоткею |
| **Map HUD** | layer-shell `overlay`, полоса сверху | Waystone-моды, rarity, pack size, механики, предупреждения под профиль | `NONE`, click-through |
| **Campaign step** | layer-shell `overlay`, угол | Текущая зона, шаг маршрута, гемы к покупке, таймер акта | `NONE`, click-through |
| **Whisper toast** | layer-shell `overlay` / mako / rofi | Кто, что, цена, stash; действия invite/tradewith/kick | `NONE` (клики по кнопкам) или rofi |
| **Dashboard** | отдельный GTK4-процесс на `special:poe` | Economy-браузер (`GtkColumnView`), настройки, планировщики, справочник, PoB | полноценный; выход при закрытии |
| **rofi** | внешний | Regex-пикер, поиск по справочнику, trade-действия | тема юзера |

### 2.5. Стек: варианты и рекомендация

| Вариант | Плюсы | Минусы | Вердикт |
|---|---|---|---|
| **A. Rust (headless daemon) + GTK4 + `gtk4-layer-shell`** | Нативный Wayland/Hyprland без веб-движка; самый зрелый `wlr-layer-shell` (click-through, `NONE`, мультимонитор); предсказуем на NVIDIA; `GSK_RENDERER=cairo` (`wl_shm`) или `gl`/`vulkan`; `GtkColumnView` + CSS для Economy; отдельный процесс дашборда возвращает память при закрытии; `gtk4` + `gtk4-layer-shell` часто уже стоят в системе | Требует правильного порядка линковки (`libgtk4-layer-shell` до `libwayland-client`); сложный зум/пан дерева пассивок в Phase 3/5 потребует `DrawingArea` (или `Relm4` для состояния) | **Выбранный стек** |
| B. Гибрид: Rust + GTK4 HUD + on-demand Web Dashboard | В игре та же легковесность GTK4, а дерево пассивок и крафт-симулятор проще верстать на web | Второй стек; поведение `xdg-open` / браузера на `special:poe` и возврат RAM зависят от браузера | Запасной вариант для Phase 3/5, если `DrawingArea` окажется тяжёлым |
| C. Rust + `sctk` + `tiny-skia` + `cosmic-text` | Минимальный оверхед и прямой контроль Wayland-буферов | Придётся писать собственный UI-тулкит | Только для постоянного HUD, если замеры покажут выход GTK4 за бюджет |
| D. Rust + `iced` + `iced_layershell` | Один бинарник, чистый Rust | `iced_layershell` менее зрелый на свежем Hyprland (фокус/мультимонитор), `wgpu` держит Vulkan-контекст | Отклонено для старта |
| E. Rust + Quickshell (Qt6/QML) | Хороший layer-shell на Hyprland | Внешний рантайм Qt6/Quickshell, два стека | Отклонено |
| F. Rust + Tauri 2 + `gtk-layer-shell` (GTK3) | Быстрая web-вёрстка | Multi-process WebKitGTK (150–400 МБ RAM), риски DMA-BUF на NVIDIA + Wayland, проблемы фокуса/click-through, медленный старт окон | Отклонено |

**Выбранный стек: A (`Rust + GTK4 + gtk4-layer-shell`).**
- `crates/poe-core` — чистая Rust-библиотека без GTK/UI (тестируется без дисплея, переносима).
- `crates/poe-daemon` (бинарник `poe-overlay`) — headless-демон + тонкий CLI `poe-overlay ipc ...`.
- `crates/poe-overlay-ui` (бинарник `poe-overlay-ui`) — GTK4 + `gtk4-layer-shell` оверлей (начинаем с `GSK_RENDERER=cairo` для компактных панелей, с замерами против `gl`/`vulkan` на 125% масштабе).
- В Phase 1+ дашборд запускается отдельным GTK4-процессом (при росте сложности можно подключить `Relm4` поверх того же GTK4).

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

## 5. Проверки спайка на Hyprland

Проверяем на реальной машине (Hyprland 0.56.2, NVIDIA RTX 3080, 2× 3440×1440 @ 125%):

1. **Хоткей → `sendshortcut` → свежий clipboard → первый кадр.** Прогнать XWayland и Wayland-режим Proton (`xwayland` из IPC), два копирования одного предмета подряд, старый буфер, тайм-аут и смену активного окна.
2. **Фокус и click-through.** Пустой `input_region` + `keyboard_interactivity = NONE`: клики, скролл и удержание кнопки под панелью, повторный показ/скрытие, Alt-Tab; отдельно проверить `ON_DEMAND` и возврат фокуса в игру.
3. **Fullscreen и путь вывода.** Проверить `OVERLAY` над borderless и фактическим fullscreen; снять из `hyprctl monitors -j` поля `solitaryBlockedBy`, `activelyTearing`, `directScanoutTo`, `directScanoutBlockedBy`, `vrr` (без панели / с панелью / после unmap) и убедиться, что скрытая панель полностью исчезает из `hyprctl layers -j`.
4. **Геометрия двух выходов (125% scale, `y = -1152`).** Четыре угла каждого монитора, граница `y = 0`, игра и курсор на разных выходах, fallback при захваченном курсоре, DPMS. Панель с первого кадра целиком на выбранном выходе без скачка.
5. **Рендереры, линковка и изоляция процессов.** Проверить порядок линковки `libgtk4-layer-shell` до `libwayland-client` на релизном бинарнике; сравнить `GSK_RENDERER=cairo`, `gl`, `vulkan` (PSS, CPU, GPU-память, чёткость шрифтов на 125%); убить `poe-overlay-ui` и убедиться, что `poe-overlay daemon` сохраняет rate limiter и принимает следующий хоткей.
6. **Протокольные вопросы Phase 2–4.** Путь и inotify для `Client.txt` под Proton; ввод не-ASCII в чат (`sendshortcut` vs `wtype`); реальные лимиты `trade2` для анонима и с `POESESSID`.

Результаты спайка — в `docs/SPIKE.md`.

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
