---
name: operator-ui
description: Design and implementation rules for the minimal, high-end operator UI — layout, components, states, tokens, accessibility, keyboard, Bangla rendering. Use when creating or modifying any screen or component.
---
# Operator UI

Canonical spec: `docs/05-UI.md`. Principle: **show less, say all**.

## Checklist for every component
- [ ] Data comes from the API; zero hard-coded numbers/ranks/statuses.
- [ ] Shows value **and** its age/source when it is evidence.
- [ ] Status = icon + text (not color alone); confidence = fill level + label + number.
- [ ] Has loading (skeleton), empty, error, degraded, read-only states.
- [ ] Keyboard reachable; visible focus ring; AA contrast; `prefers-reduced-motion` respected.
- [ ] Works at 1280 and 390 px; no horizontal scroll.
- [ ] Bangla text: `Noto Sans Bengali` fallback, line-height ≥ 1.7, no clipping.
- [ ] No external requests (fonts, icons, tiles, CDNs).

## Structure
Top bar (as-of, feed chip, actor, tabs, demo menu) → capacity strip → **queue (≤ 8 rows)** | **panel**: header+actions → why this rank → role cards → evidence → impact → alternatives → caveats → human-decides → audit → alert text. Second tab: System.

## Tokens
Use CSS variables from `05-UI §6` (light + dark). 4 px grid, 8 px radius, 1 px borders, tabular numerals. Status colors: ok / warn / risk only, always with an icon.

## Case actions
Render only what the acting role may do (`05-UI §4`). Close requires `resolution_code`. Every action → optimistic UI + audit row + queue refresh.

## Don'ts
Component libraries · chart libraries · map tiles · gradients/shadows for decoration · modal-on-modal · more than 3 status colors · hiding caveats behind tooltips · words banned by `safe-wording`.
