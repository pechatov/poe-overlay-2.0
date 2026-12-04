# Исследование: PoE2-оверлеи и мультитулы

Дата: 2026-12-04. Цель — понять, что умеет poe2mt.com, какие open-source аналоги
существуют, почему они не работают на Hyprland и какие механики на Wayland
реально работают. Это вход для [PLAN.md](PLAN.md).

---

## 1. PoE2 MultiTool (poe2mt.com) — референс

Windows-only (.NET + WPF), закрытый исходный код, freemium: Free Tier в публичном
инсталляторе, Premium Tier 1–3 открывается через Discord/Patreon. Версия 1.1.1.3,
«25 sections» в feature index и «30+ tools» в навигации.

### 1.1. Feature index (25 секций)

| # | Фича | Категория | Тир | Суть |
|---|------|-----------|-----|------|
| 01 | Price Checker | Item tools | Free | Прайс-чек предмета прямо из игры, актуальные цены рынка |
| 02 | Item Info Overlay | Item tools | Free | Компактный оверлей с практическими деталями предмета |
| 03 | Economy Overlay | Economy | T1 | Каталог валюты по лигам, сравнение рынка |
| 04 | Rune Rewards Overlay | Overlays | Free | Оверлей наград за руны (RuneShape) |
| 05 | Class Ascendancy Picker | Overlays | Free | Радиальный выбор класса/асценденции, `Shift+K`, настраивается |
| 06 | Campaign Overlay | Campaign | T2 | Гайд по кампании: локации и прогресс поверх игры |
| 07 | PoE Ninja Heatmap Overlay | Economy | T2 | Тепловая карта экономики poe.ninja |
| 08 | Selection Wheel Overlay | Overlays | Free | Радиальное меню быстрого доступа к функциям |
| 09 | Instilling Calculator Overlay | Crafting | Free | Калькулятор Instilling / Annoint |
| 10 | Crafting Simulator | Crafting | T2 | Симуляция шагов крафта, превью исходов до траты валюты |
| 11 | Well of Souls Overlay | Overlays | T1 | Помощь по системе Well of Souls |
| 12 | Stash Overlay | Stash | Free | Информация по курьеру при торговле и разборе |
| 13 | Currency Flipping Overlay | Economy | Free | Арбитраж: ликвидность, движение цен, потенциальная прибыль |
| 14 | Inventory Value Overlay | Stash | Free | Стоимость выбранного сташа с ценами по лиге |
| 15 | Regex Overlay | Regex | Free | Переиспользование regex-поисков из компактного оверлея |
| 16 | Regex Building Feature | Regex | Free | Построение regex для Waystones, Tablets, Relics, vendors |
| 17 | Service Board | Community | Free | Общественные услуги (carries, rotations), контакт в игре |
| 18 | Ritual Loot Overlay | Loot | T2 | Награды Ритуала с иконками и ценами, локальный кэш |
| 19 | Quick Upgrade Overlay | Trade | T3 | Поиск апгрейдов по профилям и trade-данным |
| 20 | Scroll Click Feature | QoL | Free | Настраиваемое поведение scroll-click для инвентаря |
| 21 | Add Item Trade Link | Trade | Free | Прямая trade-ссылка на предмет в быстром доступе |
| 22 | Favourites | Dashboard | Free | Закладки на инструменты, гайды, ресурсы |
| 23 | GGG Build Planner | Builds | Free | Официальный билд-планер GGG из мультитула |
| 24 | MultiTool Tips | Getting started | Free | Советы по шорткатам и workflow |
| 25 | Customize UI | Dashboard | Free | Режимы Artwork / Icons / Compact, кастомные тайлы и гайды |

### 1.2. Dashboard и инструменты вне feature index

Навигация сайта: Guides, Build Planner, Passive Skill Tree, Atlas Skill Tree
(Breach, Delirium, Ritual, Expedition, Abyss, Temple, Genesis Tree, Atlas Masters),
Community Crafts, Speedrun Leaderboard, Streamers, Expedition, Sekhemas Trial,
Vouchers, Service Board, Economy, Upgrade.

Тайлы дашборда по категориям: Crafting, Classes, Gear, Farming, Investment /
Currency Flipping, Inventory Value, Atlas, Gamble, Tablets, Regex, Waystones,
Builds, PoB, Alternative Leveling, Sekhema Trial, Research, Official GGG Sites,
Useful Links, MTX, Service Board.

### 1.3. Что из этого важно

- **Ядро ценности** — оверлеи поверх игры: прайс-чек, item info, экономика,
  кампания, regex, ritual, waystone. Всё остальное — дашборд-лендинг со ссылками
  на внешние ресурсы (PoB, poe.ninja, poedb, официальные сайты).
- **Premium** — в основном «умные» фичи с обработкой данных: heatmap, crafting
  simulator, ritual OCR, quick upgrade, campaign overlay.
- Паттерны UX, которые стоит перенять: горячие клавиши на всё, радиальное меню
  (selection wheel), panic hide, favourites, режимы дашборда.

---

## 2. Ландшафт open-source проектов

Каталог poe2k.com/db/tools/overlays перечисляет 34 оверлея для PoE2 (декабрь 2026).
Ниже — значимые, сгруппированные по релевантности для Linux.

### 2.1. Linux / Wayland-native — прямо релевантные

| Проект | Стек | Лицензия | Функционал | Примечание |
|--------|------|----------|------------|------------|
| [kriskruse/Waystone](https://github.com/kriskruse/waystone) | Python (GTK4 + gtk4-layer-shell) + Node «brain» | AGPL-3.0 | Прайс-чек `Alt+Z` через layer-shell; currency lookup с трендом из poe2scout; **unique scan** `Alt+X` (скриншот → CV → бейджи цен поверх уников); hotkeys через xdg-desktop-portal GlobalShortcuts; Ctrl+C через xdotool | Ближайший по духу. Parser и game data вендорены из EE2 (MIT). Только Arch + Hyprland, 7★ |
| [Meliodas8/PoE2-PriceCheck](https://github.com/Meliodas8/PoE2-PriceCheck) | Rust + Tauri 2 + React | MIT | **Не оверлей**, обычное окно: все категории poe.ninja, прайс-чек по Ctrl+C (`wl-paste --watch`), most expensive, favorites, auto-refresh, dynamic league detection | Референс poe.ninja-клиента и discovery-логики. AUR-пакет. Советует special workspace для показа поверх игры |
| [andre-lund/poe2-overlay](https://github.com/andre-lund/poe2-overlay) | Rust + Tauri 2 + Vue + gtk-layer-shell | GPL-3.0 | Прайс-чек через wlr-layer-shell OVERLAY; danger-check Waystone (Safe/Caution/Dangerous/Deadly); price sheet poe.ninja; throttle по `X-Rate-Limit`; PoE2 tooltip-стиль (Fontin, rarity colors) | Механизм переносим на Hyprland (wlr-layer-shell родом оттуда), но шорткаты — KDE-only. Хорошая документация ADR |
| [gfsd3v/hypr-exiled](https://github.com/gfsd3v/hypr-exiled) | Go + Rofi | MIT | Trade-менеджер: входящие whisper из `Client.txt` → rofi → invite / tradewith / kick / thanks; hideout и kingsmarch по клавише; бинды через `hyprctl activewindow \| grep class` | Референс trade-флоу и rofi-интеграции для Hyprland |
| [LiomyL/poe-overlay](https://github.com/LiomyL/poe-overlay) | QuickShell (QML) + Python | — | PoE1 leveling overlay для Hyprland: маршрут по актам, PoB-импорт (гемы, дерево), автозапуск через hyprctl, special workspace | Доказательство QuickShell-подхода. Только PoE1 |
| [brendancohan/PathofTrading](https://github.com/brendancohan/PathofTrading) | Python + QuickShell | — | Прайс-чек через wlr-layer-shell | Подтверждён на Wayland (KDE), «validated reference» у andre-lund |
| [5h4rkByt3/ExileWatch](https://github.com/5h4rkByt3/ExileWatch) | Rust + Tauri + gtk-layer-shell, evdev+uinput | — | Прайс-чек | Кандидат в fork base на Rust |
| LP0101/Exiled-Exchange-2 (`wayland` branch) | Electron + KWin-script + KGlobalAccel + ydotool | MIT | Полный EE2 | KDE-specific, «delicate» |

### 2.2. Windows-only — функциональные референсы

| Проект | Стек | Лицензия | Что берём |
|--------|------|----------|-----------|
| [Kvan7/Exiled-Exchange-2](https://github.com/Kvan7/Exiled-Exchange-2) (1.2k★) | Electron, fork APT | MIT | Золотой стандарт парсера item text и trade-query builder. FAQ: «one server action per button press, no process interaction = safe» |
| [Lailloken/Exile-UI](https://github.com/Lailloken/Exile-UI) (1.4k★) | AutoHotkey | MIT | Самый богатый по функционалу: item-info tooltip, act-tracker (гайд, PoB tree, gem-setup), act-decoder, stash-ninja (цены poe.ninja по stash-вкладкам), rune-ninja, chat macros, map-tracker, map-info panel, Sekhema planner, enchant finder, FilterSpoon, recombination sim, context-menu, statlas, search-strings, «Vaal Street» (exchange tracking, async trade, quick repricing), cheat-sheet toolkit |
| [XileHUD/poe_overlay](https://github.com/XileHUD/poe_overlay) (151★) | Electron / Node | GPL-3.0 | Лучший референс «базы знаний»: leveling overlay (PoB, Client.txt zone detection, speedrun timer), **merchant history** (`trade2/history`), modifiers + tiers + whittling helper, crafting currency helper, character planner, quest passives tracker, item DB, map regex, fuzzy search, локальная БД |
| [kidans/PoE2-Reliquary](https://github.com/kidans/PoE2-Reliquary) | Tauri 2 + Rust | MIT (+ запрет ML) | Tauri-мультитул: price check, currency rates (sparklines, watchlist), profile import (poe.ninja/PoB) → map warnings, atlas/map tracker (Client.txt + OCR), campaign timers, temple planner, notes, Discord RPC |
| [Sidekick-Poe/Sidekick](https://github.com/Sidekick-Poe/Sidekick) (520★) | .NET + WebView2 | — | Price check, предупреждения о опасных модах карт, сравнение билдов |
| [mttzzz/poe2-oracle](https://github.com/mttzzz/poe2-oracle) | Rust + GPUI | — | Price check + XP tracker. GPUI на Linux не умеет layer-shell |
| juddisjudd/exilecompass | — | OSS | Act/gem progress, passive tree из PoB, stash regex, speedrun timer |
| arewoz/ExileLens | — | OSS | Сравнение hovered item с билдом PoB2 → upgrade / downgrade / sidegrade |
| Denzeriko/RuneHelper | — | OSS | Цены рядом со списком лута RuneShape (OCR), keep/avoid фильтры для waystones/tablets |
| Kami-Guru/path-of-levelling-2 | — | OSS | Заметки по актам/зонам, обновление при смене зоны |
| Vyary/qutm | — | OSS | Минимальный трекер прогресса кампании |
| POE2-VibeTools/poe2-currency-overlay | — | Free | Currency rates + арбитраж, Desecrate EV, stash Net Worth, regex, Grand Expedition planner |
| Captain-VII/poe2-waystone-analyzer | — | — | Waystone: стоит ли бегать, какой tablet и Atlas Master подобрать |
| cdrg/poemarcut | — | — | Снижение цены в merchant tab на % по клавише |
| rheinze08/StashSage | — | Free | ML-оценка rare-предметов на live trade data |
| Sikaka/POE2Radar | — | — | Радар через чтение памяти процесса | ⚠️ Нарушает ToS, не рассматриваем |

### 2.3. Ниша

На Hyprland **нет** ни одного мультитула уровня poe2mt.com. Есть:
- прайс-чек-оверлей (Waystone — но AGPL, Python+Node, только Arch);
- Economy-браузер без оверлея (PoE2-PriceCheck);
- trade-менеджер без прайса (hypr-exiled);
- PoE1 leveling overlay (LiomyL).

Комбинация «прайс-чек + экономика + кампания + карты + trade + база знаний» в
одном Hyprland-native приложении — свободная ниша.

---

## 3. Почему существующие оверлеи не работают на Hyprland

Все популярные инструменты (EE2, APT, Sidekick, XileHUD, Reliquary) рисуют оверлей
через `electron-overlay-window` или Win32-хуки. На Wayland это ломается:

| Проблема | Причина | Симптом |
|----------|---------|---------|
| Оверлей не рисуется поверх игры | `electron-overlay-window` — X11-only, трекает окно игры через EWMH | EE2 issues #816, #817, #673 |
| Оверлей крадёт фокус | На Wayland нет произвольного z-order; окно-оверлей становится обычным окном | APT #1137: «price checking works only for the first binding, after that APT has the focus so I can't hover items» |
| Глобальные хоткеи не регистрируются | Wayland не даёт global key grab; Electron отказывается от portal GlobalShortcuts | EE2 #513: «Failed to register a shortcut… already registered» |
| Шорткаты ломаются при `PROTON_ENABLE_WAYLAND=1` | X11-пути инъекции клавиш не работают для native Wayland игры | EE2 #513 |

APT закрыл вопрос меткой `wontfix`. Вывод andre-lund: «These are dead ends» —
нужна re-architecture, а не форк.

---

## 4. Что реально работает на Hyprland

Проверено перечисленными выше проектами.

### 4.1. Оверлей поверх fullscreen-игры
- **wlr-layer-shell** на слое `top` или `overlay`. Hyprland рендерит layer-поверхности
  поверх окон, включая fullscreen (тот же механизм, что у waybar).
- `layerrule = blur on / xray / order / no_anim / above_lock / no_screen_share`
  — блюр под оверлеем, скрытие от OBS, порядок.
- Click-through: пустой input region или `keyboard_interactivity = none`;
  `on_demand` — фокус по клику для текстовых фильтров (andre-lund ADR-0007).

### 4.2. Хоткеи
- **`bind = MOD, KEY, exec, cmd`** → дёргает daemon по Unix-сокету. Самый простой и
  надёжный путь, ноль разрешений. Используют hypr-exiled, LiomyL.
- `hyprctl dispatch sendshortcut CTRL, C, class:^(…)$` — **инъекция клавиш в
  конкретное окно на уровне композитора**. Не нужны ydotool, uinput, xdotool и
  группы `input`. Документация: «Can be used as a workaround to global keybinds
  not working on Wayland».
- `hyprctl activewindow -j` / `clients -j` — guard: работаем только когда в фокусе
  игра (class `steam_app_2694490` для PoE2, `steam_app_238960` для PoE1).
- Альтернатива: xdg-desktop-portal GlobalShortcuts (Waystone) — работает, но
  требует портал и диалог подтверждения.
- Hyprland IPC socket2 (`$XDG_RUNTIME_DIR/hypr/<sig>/.socket2.sock`) — события
  фокуса, workspace, monitor.

### 4.3. Буфер обмена
- `wl-paste --watch` (wl-clipboard) или wayland-clipboard-протокол напрямую
  (Rust: `wayland-clipboard`, `wl-clipboard-rs`).
- Игра под Proton/XWayland: буфер бриджится в Wayland, `wl-paste` видит
  скопированный предмет (подтверждено Waystone, PoE2-PriceCheck).

### 4.4. Лог игры
- `~/.local/share/Steam/steamapps/common/Path of Exile 2/logs/Client.txt`
  (или другая SteamLibrary). Inotify/`notify` — без polling.
  Даёт: вход/выход из зон, уровень и класс персонажа, диалоги NPC, trade-whisper,
  смерти. Используют Exile-UI, XileHUD, Reliquary, hypr-exiled, LiomyL.

### 4.5. Скриншот и OCR
- `grim` / wlr-screencopy для захвата; OpenCV template matching или tesseract
  для распознавания. Waystone так делает unique scan. Дорого по CPU — только по
  запросу.

### 4.6. Полноценное окно поверх игры
- Special workspace (scratchpad): `hyprctl togglespecialworkspace poe` —
  дашборд/экономика вызывается клавишей и уходит обратно.
- `windowrule = float / pin / noborder / noblur / nofocus` для обычных окон.

---

## 5. Источники данных

| Источник | Что даёт | Особенности |
|----------|----------|-------------|
| GGG `trade2/search` + `trade2/fetch` | Листинги rare/unique/gems | Rate limit по заголовкам `X-Rate-Limit-Ip`, `X-Rate-Limit-Ip-State`, `X-Rate-Limit-Rules`. Realm `poe2`. POESESSID → личный бюджет и private leagues |
| GGG `trade2/exchange` | Bulk exchange (валюта) | Тот же rate limit |
| GGG `trade2/history` | Merchant history | Нужна сессия (XileHUD) |
| poe.ninja `/poe2/api/economy/exchange/...` | Валюта, фрагменты, эссенции, руны, гемы | Exchange-API. Отвечает **200 с пустым `lines`** на неправильную категорию — валидировать |
| poe.ninja `/poe2/api/economy/stash/...` | Уники, tablets | Stash-API, другая схема ответа. `primaryValue` в divine |
| poe.ninja builds | Снапшоты билдов | Для profile-aware предупреждений (Reliquary) |
| poe2scout | Цены валюты | Fallback для Waystone |
| poeprices.info | ML-оценка rare | Опционально |
| RePoE | Дампы game data: world areas, mods, bases, tags | Обновлять на патч |
| poedb.tw / poewiki | Тиры модов, базы, уники, гайды | Справочник |
| PoB export code | Билд игрока | Гемы, дерево, гир — для leveling и upgrade-сравнения |
| `Client.txt` | События игры | См. 4.4 |

Иконки предметов — не bundle, а ссылка на CDN GGG (подход Meliodas8).

---

## 6. ToS: что можно и что нельзя

GGG никогда официально не одобряет сторонние инструменты. Критерии «safe»
(EE2 FAQ, Exile-UI transparency notice, andre-lund research):

- ✅ один server action на нажатие клавиши;
- ✅ нет взаимодействия с процессом игры (ни инъекций, ни памяти);
- ✅ чтение `Client.txt` и буфера обмена — официальные каналы;
- ✅ self-throttle по `X-Rate-Limit`;
- ⚠️ инъекция клавиш (Ctrl+C) — серая зона, но так делают все (Electron-оверлеи
  тоже шлют Ctrl+C). На Hyprland это `sendshortcut` на уровне композитора —
  неотличимо от нажатия пользователем;
- ❌ чтение памяти процесса (POE2Radar) — бан-риск;
- ❌ автоматизация геймплея (auto-loot, авто-ответы без подтверждения).

---

## 7. Выводы

1. poe2mt.com — Windows-only, closed-source, freemium; его сила — набор оверлеев
   и дашборд-хаб. Прямого аналога на Linux нет.
2. Все Electron/.NET-оверлеи на Wayland сломаны архитектурно; рабочие решения
   используют **wlr-layer-shell + clipboard + Client.txt**.
3. На Hyprland есть уникальные примитивы, которых нет у других:
   `hyprctl dispatch sendshortcut` (инъекция без разрешений), `bind → exec → socket`
   (хоткеи без портала), special workspace, layerrule, IPC events, rofi.
4. Готовые куски: parser/query builder из EE2 (MIT), poe.ninja discovery из
   PoE2-PriceCheck (MIT), trade-флоу из hypr-exiled (MIT), knowledge-base UX из
   XileHUD (GPL — только как behavioral reference).
5. Ниша свободна: Hyprland-native мультитул с прайс-чеком, экономикой, кампанией,
   картами и trade — см. [PLAN.md](PLAN.md).
