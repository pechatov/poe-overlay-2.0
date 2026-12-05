use crate::item::{ItemKind, ItemRarity, ItemStats, ModKind, ModLine, ParsedItem};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ParseError {
    #[error("clipboard does not contain a Path of Exile item")]
    NotAnItem,
    #[error("item header is incomplete")]
    IncompleteHeader,
}

/// Fast check to determine whether clipboard text looks like a PoE / PoE 2 item.
pub fn is_poe_item_text(raw: &str) -> bool {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return false;
    }
    // A real copy always has `Rarity:` with a known value on line 1 or 2 (after `Item Class:`);
    // arbitrary text such as `Rarity: High` must never reach the trade2 query builder.
    trimmed
        .lines()
        .take(2)
        .filter_map(|l| l.trim().strip_prefix("Rarity:"))
        .any(|r| parse_rarity(r.trim()) != ItemRarity::Unknown)
}

pub fn parse_item(raw: &str) -> Result<ParsedItem, ParseError> {
    let normalized = raw.replace("\r\n", "\n");
    let trimmed = normalized.trim();
    if !is_poe_item_text(trimmed) {
        return Err(ParseError::NotAnItem);
    }

    let sections: Vec<Vec<&str>> = trimmed
        .split("\n--------\n")
        .map(|sec| {
            sec.lines()
                .map(str::trim)
                .filter(|l| !l.is_empty())
                .collect::<Vec<_>>()
        })
        .filter(|sec| !sec.is_empty())
        .collect();

    if sections.is_empty() {
        return Err(ParseError::IncompleteHeader);
    }

    // Section 0: Item Class, Rarity, Name/Base
    let header = &sections[0];
    let mut item_class = String::new();
    let mut rarity = ItemRarity::Unknown;
    let mut title_lines: Vec<&str> = Vec::new();

    for &line in header {
        if let Some(rest) = line.strip_prefix("Item Class:") {
            item_class = rest.trim().to_string();
        } else if let Some(rest) = line.strip_prefix("Rarity:") {
            rarity = parse_rarity(rest.trim());
        } else {
            title_lines.push(line);
        }
    }

    if rarity == ItemRarity::Unknown {
        return Err(ParseError::NotAnItem);
    }
    if title_lines.is_empty() {
        return Err(ParseError::IncompleteHeader);
    }

    let (name, base_type, base_type_exact) = match rarity {
        ItemRarity::Rare | ItemRarity::Unique if title_lines.len() >= 2 => (
            Some(title_lines[0].to_string()),
            title_lines[1].to_string(),
            true,
        ),
        ItemRarity::Magic => {
            let full = title_lines.last().unwrap().to_string();
            let (resolved_base, exact) = resolve_magic_base_type(&full, &item_class);
            (Some(full), resolved_base, exact)
        }
        _ => (None, title_lines.last().unwrap().to_string(), true),
    };

    let mut item_level: Option<u32> = None;
    let mut quality: Option<u32> = None;
    let mut stack_size: Option<u32> = None;
    let mut stack_max: Option<u32> = None;
    let mut gem_level: Option<u32> = None;
    let mut waystone_tier: Option<u32> = None;
    let mut sockets: u32 = 0;
    let mut corrupted = false;
    let mut unidentified = false;
    let mut mirrored = false;

    let mut phys_min_max: Option<(f64, f64)> = None;
    let mut elem_ranges: Vec<(f64, f64)> = Vec::new();
    let mut chaos_min_max: Option<(f64, f64)> = None;
    let mut stats = ItemStats::default();
    let mut mods: Vec<ModLine> = Vec::new();

    // Parse remaining sections.
    let mut seen_item_level = false;

    for section in &sections[1..] {
        if is_note_or_flavour_section(section, rarity) {
            continue;
        }

        // Check single-flag sections (Corrupted / Unidentified / Mirrored).
        if section.len() == 1 {
            match section[0] {
                "Corrupted" => {
                    corrupted = true;
                    continue;
                }
                "Unidentified" => {
                    unidentified = true;
                    continue;
                }
                "Mirrored" => {
                    mirrored = true;
                    continue;
                }
                _ => {}
            }
        }

        // Skip Requirements section.
        if section
            .first()
            .is_some_and(|l| l.starts_with("Requirements:"))
        {
            continue;
        }

        // Check if this section is primarily properties/metadata.
        let mut section_has_only_meta = true;
        let mut section_mods: Vec<ModLine> = Vec::new();
        // Advanced mod tiers do not cross `--------` section boundaries.
        let mut pending_tier: Option<String> = None;

        for &line in section {
            if line.starts_with('{') && line.ends_with('}') {
                // Advanced mod description from Ctrl+Alt+C:
                // e.g. { Prefix Modifier "Tyrannical" (Tier: 2) — Damage, Physical, Attack }
                pending_tier = extract_tier_from_advanced(line);
                continue;
            }

            if line == "Corrupted" {
                corrupted = true;
                continue;
            }
            if line == "Unidentified" {
                unidentified = true;
                continue;
            }
            if line == "Mirrored" {
                mirrored = true;
                continue;
            }

            if let Some(rest) = line.strip_prefix("Item Level:") {
                item_level = parse_first_u32(rest);
                seen_item_level = true;
                continue;
            }
            if let Some(rest) = line.strip_prefix("Quality:") {
                quality = parse_first_u32(rest);
                continue;
            }
            if let Some(rest) = line.strip_prefix("Stack Size:") {
                let parts: Vec<&str> = rest.trim().split('/').collect();
                stack_size = parts.first().and_then(|s| parse_first_u32(s));
                stack_max = parts.get(1).and_then(|s| parse_first_u32(s));
                continue;
            }
            if let Some(rest) = line
                .strip_prefix("Level:")
                .or_else(|| line.strip_prefix("Gem Level:"))
            {
                gem_level = parse_first_u32(rest);
                continue;
            }
            if let Some(rest) = line.strip_prefix("Waystone Tier:") {
                waystone_tier = parse_first_u32(rest);
                continue;
            }
            if let Some(rest) = line.strip_prefix("Sockets:") {
                sockets = rest
                    .split_whitespace()
                    .filter(|tok| !tok.is_empty())
                    .count() as u32;
                continue;
            }
            if let Some(rest) = line.strip_prefix("Physical Damage:") {
                phys_min_max = parse_damage_range(rest);
                continue;
            }
            if let Some(rest) = line.strip_prefix("Elemental Damage:") {
                for part in rest.split(',') {
                    if let Some(r) = parse_damage_range(part) {
                        elem_ranges.push(r);
                    }
                }
                continue;
            }
            if let Some(rest) = line.strip_prefix("Chaos Damage:") {
                chaos_min_max = parse_damage_range(rest);
                continue;
            }
            if let Some(rest) = line.strip_prefix("Critical Hit Chance:") {
                stats.crit_chance = parse_first_f64(rest);
                continue;
            }
            if let Some(rest) = line.strip_prefix("Attacks per Second:") {
                stats.aps = parse_first_f64(rest);
                continue;
            }
            if let Some(rest) = line.strip_prefix("Armour:") {
                stats.armour = parse_first_u32(rest);
                continue;
            }
            if let Some(rest) = line.strip_prefix("Evasion Rating:") {
                stats.evasion = parse_first_u32(rest);
                continue;
            }
            if let Some(rest) = line.strip_prefix("Energy Shield:") {
                stats.energy_shield = parse_first_u32(rest);
                continue;
            }
            if let Some(rest) = line.strip_prefix("Spirit:") {
                stats.spirit = parse_first_u32(rest);
                continue;
            }
            if let Some(rest) = line.strip_prefix("Block chance:") {
                stats.block_chance = parse_first_u32(rest);
                continue;
            }

            if is_non_mod_info_line(line) {
                continue;
            }

            // Potential mod line.
            if seen_item_level
                || has_mod_tag(line)
                || rarity == ItemRarity::Rare
                || rarity == ItemRarity::Magic
                || rarity == ItemRarity::Unique
            {
                section_has_only_meta = false;
                let mod_line = parse_mod_line(line, pending_tier.clone());
                section_mods.push(mod_line);
            }
        }

        if !section_has_only_meta && !section_mods.is_empty() {
            // Avoid treating currency description text or instruction text as mods.
            if rarity != ItemRarity::Currency && rarity != ItemRarity::Gem {
                mods.extend(section_mods);
            }
        }
    }

    // Compute weapon DPS when APS is present.
    if let Some(aps) = stats.aps {
        let pdps = phys_min_max.map(|(lo, hi)| ((lo + hi) * 0.5) * aps);
        let edps = if !elem_ranges.is_empty() {
            let sum_avg: f64 = elem_ranges.iter().map(|(lo, hi)| (lo + hi) * 0.5).sum();
            Some(sum_avg * aps)
        } else {
            None
        };
        let cdps = chaos_min_max.map(|(lo, hi)| ((lo + hi) * 0.5) * aps);
        let total = pdps.unwrap_or(0.0) + edps.unwrap_or(0.0) + cdps.unwrap_or(0.0);
        stats.pdps = pdps.map(round1);
        stats.edps = edps.map(round1);
        if total > 0.0 {
            stats.dps = Some(round1(total));
        }
    }

    let kind = classify_kind(&item_class, rarity, &base_type);

    // Hash excludes Stack Size so stacked currency hits the same cache entry.
    let hash_input: String = trimmed
        .lines()
        .filter(|l| !l.trim_start().starts_with("Stack Size:"))
        .collect::<Vec<_>>()
        .join("\n");
    let hash = ParsedItem::compute_hash(&hash_input);

    Ok(ParsedItem {
        item_class,
        rarity,
        kind,
        name,
        base_type,
        base_type_exact,
        item_level,
        quality,
        stack_size,
        stack_max,
        gem_level,
        waystone_tier,
        sockets,
        corrupted,
        unidentified,
        mirrored,
        stats,
        mods,
        hash,
    })
}

fn parse_rarity(s: &str) -> ItemRarity {
    match s.to_ascii_lowercase().as_str() {
        "normal" => ItemRarity::Normal,
        "magic" => ItemRarity::Magic,
        "rare" => ItemRarity::Rare,
        "unique" => ItemRarity::Unique,
        "currency" => ItemRarity::Currency,
        "gem" => ItemRarity::Gem,
        _ => ItemRarity::Unknown,
    }
}

fn classify_kind(item_class: &str, rarity: ItemRarity, base_type: &str) -> ItemKind {
    let cls = item_class.to_ascii_lowercase();
    let base = base_type.to_ascii_lowercase();

    if cls.contains("waystone") || base.contains("waystone") {
        return ItemKind::Waystone;
    }
    if rarity == ItemRarity::Gem || cls.contains("gem") {
        return ItemKind::Gem;
    }
    if cls.contains("socketable")
        || cls.contains("soul core")
        || base.contains("rune")
        || base.contains("soul core")
    {
        return ItemKind::RuneOrSoulCore;
    }
    if cls.contains("omen") || base.starts_with("omen of ") {
        return ItemKind::Omen;
    }
    if cls.contains("catalyst") || base.ends_with("catalyst") {
        return ItemKind::Catalyst;
    }
    if base.starts_with("distilled ") {
        return ItemKind::DistilledEmotion;
    }
    if base.contains("essence of ") {
        return ItemKind::Essence;
    }
    if cls.contains("tablet") || base.contains("tablet") {
        return ItemKind::Tablet;
    }
    if cls.contains("fragment") || cls.contains("pinnacle") {
        return ItemKind::Fragment;
    }
    if rarity == ItemRarity::Currency || cls.contains("currency") {
        return ItemKind::Currency;
    }
    if cls.contains("relic") {
        return ItemKind::Relic;
    }
    if cls.contains("jewel") {
        return ItemKind::Jewel;
    }
    if cls.contains("flask") || cls.contains("charm") {
        return ItemKind::FlaskOrCharm;
    }
    if rarity == ItemRarity::Unique {
        return ItemKind::UniqueGear;
    }
    if matches!(
        rarity,
        ItemRarity::Rare | ItemRarity::Magic | ItemRarity::Normal
    ) {
        return ItemKind::Gear;
    }
    ItemKind::Other
}

fn has_mod_tag(line: &str) -> bool {
    line.ends_with("(implicit)")
        || line.ends_with("(enchant)")
        || line.ends_with("(rune)")
        || line.ends_with("(fractured)")
        || line.ends_with("(desecrated)")
}

fn is_note_or_flavour_section(section: &[&str], rarity: ItemRarity) -> bool {
    if section.is_empty() {
        return true;
    }
    let first = section[0];
    if first.starts_with("Allocates ") {
        return false;
    }
    if first.starts_with("Note:")
        || first.starts_with("Right click")
        || first.starts_with("Right-click")
        || first.starts_with("Shift click")
        || first.starts_with("Place into")
        || first.starts_with("Can be used in")
        || first.starts_with("Hold Alt")
    {
        return true;
    }
    // Unique flavour text usually has no numbers and no mod tags, often wrapped in quotes or poetic prose.
    if rarity == ItemRarity::Unique
        && section.iter().all(|l| {
            !has_mod_tag(l)
                && !l.chars().any(|c| c.is_ascii_digit())
                && !l.contains(':')
                && !l.starts_with('{')
                && *l != "Corrupted"
                && *l != "Unidentified"
                && *l != "Mirrored"
        })
    {
        // Only treat as flavour if lines don't look like boolean unique mods ("Cannot be Frozen", "You can apply...").
        let looks_like_mod = section.iter().any(|l| {
            let low = l.to_ascii_lowercase();
            low.starts_with("cannot ")
                || low.starts_with("you ")
                || low.starts_with("your ")
                || low.starts_with("grants ")
                || low.starts_with("skills ")
                || low.starts_with("attacks ")
                || low.starts_with("spells ")
                || low.starts_with("allies ")
                || low.starts_with("enemies ")
                || low.starts_with("minions ")
                || low.starts_with("hits ")
                || low.starts_with("gain ")
                || low.contains("instead of")
                || low.contains("never ")
                || low.contains("always ")
        });
        if !looks_like_mod {
            return true;
        }
    }
    false
}

fn is_non_mod_info_line(line: &str) -> bool {
    line.starts_with("Note:")
        || line.starts_with("Right click")
        || line.starts_with("Right-click")
        || line.starts_with("Shift click")
        || line.starts_with("Place into")
        || line.starts_with("Can be used in")
        || line.starts_with("Weapon Range:")
        || line.starts_with("Reload Time:")
        || line.starts_with("Requires ")
        || line.starts_with("Waystone Drop Chance:")
        || line.starts_with("Monster Pack Size:")
        || line.starts_with("Item Rarity:")
        || line.starts_with("Item Quantity:")
        || line.starts_with("Area Level:")
        || line.starts_with("Radius:")
        || line.starts_with("Limited to:")
        || line.starts_with("Charm Slots:")
        || line.starts_with("Duration:")
        || line.starts_with("Recovers ")
        || line.starts_with("Consumes ")
        || line.starts_with("Currently has ")
        || line.starts_with("Experience:")
        || line.starts_with("Cost:")
        || line.starts_with("Cast Time:")
        || line.starts_with("Attack Speed:")
        || line.starts_with("Attack Damage:")
        || line.starts_with("Reservation:")
        || line.starts_with("Tier:")
}

fn parse_mod_line(raw: &str, tier: Option<String>) -> ModLine {
    let (kind, clean) = if let Some(s) = raw.strip_suffix("(implicit)") {
        (ModKind::Implicit, s.trim())
    } else if let Some(s) = raw.strip_suffix("(enchant)") {
        (ModKind::Enchant, s.trim())
    } else if let Some(s) = raw.strip_suffix("(rune)") {
        (ModKind::Rune, s.trim())
    } else if let Some(s) = raw.strip_suffix("(fractured)") {
        (ModKind::Fractured, s.trim())
    } else if let Some(s) = raw.strip_suffix("(desecrated)") {
        (ModKind::Desecrated, s.trim())
    } else {
        (ModKind::Explicit, raw.trim())
    };

    // Strip any inline range annotations from Ctrl+Alt+C like `(12-18)` -> keep rolled number.
    let without_ranges = strip_alt_roll_ranges(clean);
    let (template, values) = templatize_mod(&without_ranges);

    ModLine {
        kind,
        text: without_ranges,
        template,
        values,
        tier,
    }
}

/// Remove parenthesized roll range annotations from Ctrl+Alt+C like `15(10-20)` -> `15`.
fn strip_alt_roll_ranges(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let chars: Vec<char> = s.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        if chars[i] == '(' {
            // Check if inside parens is a numeric range like `10-20` or `0.5-1.5` or `-10--5`.
            let mut j = i + 1;
            let mut has_dash = false;
            let mut only_range_chars = true;
            while j < chars.len() && chars[j] != ')' {
                let c = chars[j];
                if c == '-' || c == '–' {
                    has_dash = true;
                } else if !(c.is_ascii_digit() || c == '.' || c == '+' || c == '%') {
                    only_range_chars = false;
                    break;
                }
                j += 1;
            }
            if j < chars.len() && chars[j] == ')' && has_dash && only_range_chars {
                i = j + 1;
                continue;
            }
        }
        out.push(chars[i]);
        i += 1;
    }
    out
}

/// Replace numeric tokens with `#` and extract their f64 values.
pub fn templatize_mod(text: &str) -> (String, Vec<f64>) {
    let mut template = String::with_capacity(text.len());
    let mut values = Vec::new();
    let bytes = text.as_bytes();
    let mut i = 0;

    while i < bytes.len() {
        let b = bytes[i];
        let is_signed_num = (b == b'+' || b == b'-')
            && i + 1 < bytes.len()
            && bytes[i + 1].is_ascii_digit()
            && (i == 0 || !bytes[i - 1].is_ascii_alphanumeric());

        if b.is_ascii_digit() || is_signed_num {
            let start = i;
            let keep_plus = b == b'+';
            if b == b'+' || b == b'-' {
                i += 1;
            }
            while i < bytes.len() && (bytes[i].is_ascii_digit() || bytes[i] == b'.') {
                i += 1;
            }
            let num_str = &text[start..i];
            if let Ok(val) = num_str.parse::<f64>() {
                values.push(val);
                if keep_plus {
                    template.push('+');
                }
                template.push('#');
            } else {
                template.push_str(num_str);
            }
        } else {
            let ch = text[i..].chars().next().unwrap();
            template.push(ch);
            i += ch.len_utf8();
        }
    }

    (template, values)
}

fn extract_tier_from_advanced(line: &str) -> Option<String> {
    let idx = line.find("(Tier:")?;
    let rest = &line[idx + 6..];
    let end = rest.find(')')?;
    let tier_num = rest[..end].trim();
    if tier_num.is_empty() {
        None
    } else {
        Some(format!("T{tier_num}"))
    }
}

fn parse_first_u32(s: &str) -> Option<u32> {
    let digits: String = s
        .chars()
        .skip_while(|c| !c.is_ascii_digit())
        .take_while(|c| c.is_ascii_digit() || *c == ',')
        .filter(|c| c.is_ascii_digit())
        .collect();
    digits.parse().ok()
}

fn parse_first_f64(s: &str) -> Option<f64> {
    let num: String = s
        .chars()
        .skip_while(|c| !c.is_ascii_digit() && *c != '.')
        .take_while(|c| c.is_ascii_digit() || *c == '.')
        .collect();
    num.parse().ok()
}

fn parse_damage_range(s: &str) -> Option<(f64, f64)> {
    let cleaned = s.split('(').next().unwrap_or(s).trim();
    let (lo, hi) = cleaned.split_once('-')?;
    let lo = parse_first_f64(lo)?;
    let hi = parse_first_f64(hi)?;
    Some((lo, hi))
}

fn round1(v: f64) -> f64 {
    (v * 10.0).round() / 10.0
}

/// Resolve the canonical base type of a Magic item that may have prefix/suffix affixes
/// in its single title line (e.g. "Sanguine Breach Ring of the Magma" -> ("Breach Ring", true)).
fn resolve_magic_base_type(full_title: &str, item_class: &str) -> (String, bool) {
    // Strip trailing suffix `" of ..."` first for cleaner matching.
    let without_suffix = full_title
        .split(" of ")
        .next()
        .unwrap_or(full_title)
        .trim();

    // Special canonical pattern for Waystones: e.g. "Overlord's Waystone (Tier 15) of Flames".
    if item_class.to_ascii_lowercase().contains("waystone")
        && let Some(idx) = without_suffix.find("Waystone")
    {
        return (without_suffix[idx..].trim().to_string(), true);
    }

    // Match against known PoE 2 base types for the item class (longest match wins).
    let candidates = known_bases_for_class(item_class);
    let mut best: Option<&str> = None;
    for &base in candidates {
        if let Some(pos) = without_suffix.find(base) {
            let at_start = pos == 0 || without_suffix.as_bytes()[pos - 1] == b' ';
            let end = pos + base.len();
            let at_end = end == without_suffix.len();
            if at_start && at_end && best.is_none_or(|prev| base.len() > prev.len()) {
                best = Some(base);
            }
        }
    }
    if let Some(matched) = best {
        return (matched.to_string(), true);
    }

    // Fallback: return suffix-stripped title, marked non-exact so trade2 filters by category
    // instead of sending an affixed name as an exact `query.type`.
    (without_suffix.to_string(), false)
}

fn known_bases_for_class(item_class: &str) -> &'static [&'static str] {
    match item_class.to_ascii_lowercase().as_str() {
        "rings" => &[
            "Iron Ring",
            "Lazuli Ring",
            "Ruby Ring",
            "Sapphire Ring",
            "Topaz Ring",
            "Amethyst Ring",
            "Emerald Ring",
            "Pearl Ring",
            "Prismatic Ring",
            "Gold Ring",
            "Unset Ring",
            "Breach Ring",
            "Dusk Ring",
            "Gloam Ring",
            "Tenebrous Ring",
        ],
        "amulets" => &[
            "Crimson Amulet",
            "Azure Amulet",
            "Amber Amulet",
            "Jade Amulet",
            "Lapis Amulet",
            "Lunar Amulet",
            "Bloodstone Amulet",
            "Stellar Amulet",
            "Solar Amulet",
            "Gold Amulet",
        ],
        "belts" => &[
            "Rawhide Belt",
            "Linen Belt",
            "Wide Belt",
            "Long Belt",
            "Plate Belt",
            "Ornate Belt",
            "Mail Belt",
            "Double Belt",
            "Heavy Belt",
            "Utility Belt",
            "Fine Belt",
        ],
        "jewels" => &[
            "Ruby",
            "Emerald",
            "Sapphire",
            "Time-Lost Ruby",
            "Time-Lost Emerald",
            "Time-Lost Sapphire",
        ],
        "life flasks" => &[
            "Lesser Life Flask",
            "Medium Life Flask",
            "Greater Life Flask",
            "Grand Life Flask",
            "Giant Life Flask",
            "Colossal Life Flask",
            "Gargantuan Life Flask",
            "Transcendent Life Flask",
            "Ultimate Life Flask",
        ],
        "mana flasks" => &[
            "Lesser Mana Flask",
            "Medium Mana Flask",
            "Greater Mana Flask",
            "Grand Mana Flask",
            "Giant Mana Flask",
            "Colossal Mana Flask",
            "Gargantuan Mana Flask",
            "Transcendent Mana Flask",
            "Ultimate Mana Flask",
        ],
        "charms" => &[
            "Thawing Charm",
            "Staunching Charm",
            "Antidote Charm",
            "Dousing Charm",
            "Grounding Charm",
            "Stone Charm",
            "Silver Charm",
            "Ruby Charm",
            "Sapphire Charm",
            "Topaz Charm",
            "Amethyst Charm",
            "Golden Charm",
        ],
        "quarterstaves" => &[
            "Wrapped Quarterstaff",
            "Long Quarterstaff",
            "Gothic Quarterstaff",
            "Crackling Quarterstaff",
            "Crescent Quarterstaff",
            "Steelpoint Quarterstaff",
            "Slicing Quarterstaff",
            "Barrier Quarterstaff",
            "Hefty Quarterstaff",
            "Smooth Quarterstaff",
            "Advanced Long Quarterstaff",
            "Advanced Gothic Quarterstaff",
            "Advanced Crackling Quarterstaff",
            "Advanced Crescent Quarterstaff",
            "Advanced Barrier Quarterstaff",
            "Expert Long Quarterstaff",
            "Expert Gothic Quarterstaff",
            "Expert Crackling Quarterstaff",
            "Expert Crescent Quarterstaff",
            "Expert Slicing Quarterstaff",
            "Expert Barrier Quarterstaff",
        ],
        "tablets" => &[
            "Precursor Tablet",
            "Breach Precursor Tablet",
            "Delirium Precursor Tablet",
            "Expedition Precursor Tablet",
            "Ritual Precursor Tablet",
            "Overseer Precursor Tablet",
        ],
        _ => &[],
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn golden_currency_divine_orb() {
        let raw = r#"Item Class: Stackable Currency
Rarity: Currency
Divine Orb
--------
Stack Size: 14/20
--------
Randomises the values of the random modifiers on an item
--------
Right click this item then left click a magic, rare or unique item to apply it.
Shift click to unstack."#;

        let item = parse_item(raw).unwrap();
        assert_eq!(item.rarity, ItemRarity::Currency);
        assert_eq!(item.kind, ItemKind::Currency);
        assert_eq!(item.base_type, "Divine Orb");
        assert_eq!(item.stack_size, Some(14));
        assert_eq!(item.stack_max, Some(20));
        assert!(item.mods.is_empty());

        // Different stack size must hash identically for caching.
        let raw2 = raw.replace("14/20", "1/20");
        let item2 = parse_item(&raw2).unwrap();
        assert_eq!(item.hash, item2.hash);
    }

    #[test]
    fn golden_rare_quarterstaff_with_dps() {
        let raw = r#"Item Class: Quarterstaves
Rarity: Rare
Blight Spire
Expert Gothic Quarterstaff
--------
Quality: +20% (augmented)
Physical Damage: 185-315 (augmented)
Elemental Damage: 42-88 (augmented)
Critical Hit Chance: 11.50%
Attacks per Second: 1.68 (augmented)
--------
Requirements:
Level: 78
Dex: 130
Int: 130
--------
Sockets: S S
--------
Item Level: 82
--------
+40% to Physical Damage (rune)
--------
142% increased Physical Damage
Adds 24 to 48 Physical Damage
Adds 42 to 88 Lightning Damage
20% increased Attack Speed
+28 to Dexterity"#;

        let item = parse_item(raw).unwrap();
        assert_eq!(item.rarity, ItemRarity::Rare);
        assert_eq!(item.kind, ItemKind::Gear);
        assert_eq!(item.name.as_deref(), Some("Blight Spire"));
        assert_eq!(item.base_type, "Expert Gothic Quarterstaff");
        assert_eq!(item.quality, Some(20));
        assert_eq!(item.item_level, Some(82));
        assert_eq!(item.sockets, 2);
        assert_eq!(item.stats.pdps, Some(420.0));
        assert_eq!(item.stats.edps, Some(109.2));
        assert_eq!(item.stats.dps, Some(529.2));
        assert_eq!(item.mods.len(), 6);
        assert_eq!(item.mods[0].kind, ModKind::Rune);
        assert_eq!(item.mods[1].kind, ModKind::Explicit);
        assert_eq!(item.mods[1].template, "#% increased Physical Damage");
        assert_eq!(item.mods[1].values, vec![142.0]);
        assert_eq!(item.mods[2].template, "Adds # to # Physical Damage");
        assert_eq!(item.mods[2].values, vec![24.0, 48.0]);
    }

    #[test]
    fn golden_unique_ring_filters_flavour() {
        let raw = r#"Item Class: Rings
Rarity: Unique
Ingenuity
Utility Belt
--------
Item Level: 81
--------
20% of Flask Recovery applied Instantly (implicit)
--------
74% increased bonuses gained from Equipped Rings
--------
"Genius is the art of making the impossible look effortless.""#;

        let item = parse_item(raw).unwrap();
        assert_eq!(item.rarity, ItemRarity::Unique);
        assert_eq!(item.kind, ItemKind::UniqueGear);
        assert_eq!(item.name.as_deref(), Some("Ingenuity"));
        assert_eq!(item.base_type, "Utility Belt");
        assert_eq!(item.mods.len(), 2);
        assert_eq!(item.mods[0].kind, ModKind::Implicit);
        assert_eq!(item.mods[1].values, vec![74.0]);
    }

    #[test]
    fn golden_waystone_and_corrupted() {
        let raw = r#"Item Class: Waystones
Rarity: Rare
Grim Passage
Waystone (Tier 15)
--------
Waystone Tier: 15
Waystone Drop Chance: +220% (augmented)
Monster Pack Size: +28% (augmented)
Item Rarity: +95% (augmented)
--------
Item Level: 80
--------
Monsters deal 35% of Damage as Extra Cold
42% increased Monster Damage
Area has patches of Burning Ground
--------
Corrupted"#;

        let item = parse_item(raw).unwrap();
        assert_eq!(item.kind, ItemKind::Waystone);
        assert_eq!(item.waystone_tier, Some(15));
        assert!(item.corrupted);
        assert_eq!(item.mods.len(), 3);
    }

    #[test]
    fn golden_advanced_alt_copy_extracts_tier_and_strips_range() {
        let raw = r#"Item Class: Rings
Rarity: Rare
Viper Loop
Breach Ring
--------
Item Level: 82
--------
{ Prefix Modifier "Resplendent" (Tier: 1) — Life }
+114(100-119) to maximum Life
{ Suffix Modifier "of the Magma" (Tier: 2) — Elemental, Fire, Resistance }
+38(36-41)% to Fire Resistance"#;

        let item = parse_item(raw).unwrap();
        assert_eq!(item.mods.len(), 2);
        assert_eq!(item.mods[0].tier.as_deref(), Some("T1"));
        assert_eq!(item.mods[0].text, "+114 to maximum Life");
        assert_eq!(item.mods[0].template, "+# to maximum Life");
        assert_eq!(item.mods[0].values, vec![114.0]);
        assert_eq!(item.mods[1].tier.as_deref(), Some("T2"));
        assert_eq!(item.mods[1].text, "+38% to Fire Resistance");
        assert_eq!(item.mods[1].values, vec![38.0]);
    }

    #[test]
    fn golden_multiline_hybrid_mod_preserves_tier_across_lines() {
        let raw = r#"Item Class: Quarterstaves
Rarity: Rare
Hybrid Staff
Expert Gothic Quarterstaff
--------
Item Level: 82
--------
{ Prefix Modifier "Emperor's" (Tier: 1) — Damage, Physical, Attack }
78(75-79)% increased Physical Damage
+174(150-200) to Accuracy Rating
{ Suffix Modifier "of the Lynx" (Tier: 3) — Attribute }
+28(25-30) to Dexterity"#;

        let item = parse_item(raw).unwrap();
        assert_eq!(item.mods.len(), 3);
        assert_eq!(item.mods[0].tier.as_deref(), Some("T1"));
        assert_eq!(item.mods[0].text, "78% increased Physical Damage");
        assert_eq!(item.mods[1].tier.as_deref(), Some("T1"));
        assert_eq!(item.mods[1].text, "+174 to Accuracy Rating");
        assert_eq!(item.mods[2].tier.as_deref(), Some("T3"));
        assert_eq!(item.mods[2].text, "+28 to Dexterity");
    }

    #[test]
    fn golden_magic_item_with_affixes_resolves_canonical_base() {
        let raw = r#"Item Class: Rings
Rarity: Magic
Sanguine Breach Ring of the Magma
--------
Item Level: 82
--------
+88 to maximum Life
+34% to Fire Resistance"#;

        let item = parse_item(raw).unwrap();
        assert_eq!(item.rarity, ItemRarity::Magic);
        assert_eq!(item.name.as_deref(), Some("Sanguine Breach Ring of the Magma"));
        assert_eq!(item.base_type, "Breach Ring");
        assert!(item.base_type_exact);
        assert_eq!(item.mods.len(), 2);

        let raw_waystone = r#"Item Class: Waystones
Rarity: Magic
Overlord's Waystone (Tier 15) of Flames
--------
Waystone Tier: 15
--------
Item Level: 80
--------
Monsters deal 25% of Damage as Extra Fire"#;
        let ws = parse_item(raw_waystone).unwrap();
        assert_eq!(ws.base_type, "Waystone (Tier 15)");
        assert!(ws.base_type_exact);

        let raw_unknown = r#"Item Class: Gloves
Rarity: Magic
Vigorous Custom Unknown Wraps of Skill
--------
Item Level: 75
--------
+50 to maximum Life"#;
        let unk = parse_item(raw_unknown).unwrap();
        assert!(!unk.base_type_exact);

        let raw_tablet = r#"Item Class: Tablets
Rarity: Magic
Teeming Breach Precursor Tablet of Radiance
--------
Item Level: 80
--------
10% increased Quantity of Items found in your Maps
5% increased Monster Pack Size in your Maps"#;
        let tab = parse_item(raw_tablet).unwrap();
        assert_eq!(tab.kind, ItemKind::Tablet);
        assert!(!tab.kind.is_commodity());
        assert_eq!(tab.base_type, "Breach Precursor Tablet");
        assert!(tab.base_type_exact);
    }

    #[test]
    fn non_item_text_rejected() {
        assert!(parse_item("hello world").is_err());
        assert!(!is_poe_item_text("just a random clipboard string"));
    }

    #[test]
    fn unrecognized_rarity_header_is_not_an_item() {
        let raw = "Rarity: High\nInternal notes";
        assert!(!is_poe_item_text(raw));
        assert!(matches!(parse_item(raw), Err(ParseError::NotAnItem)));

        let with_class = "Item Class: Notes\nRarity: Secret\nQuarterly plan";
        assert!(!is_poe_item_text(with_class));
        assert!(parse_item(with_class).is_err());
    }
}
