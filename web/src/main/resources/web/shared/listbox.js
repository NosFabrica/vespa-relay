// The highlighted row of a listbox whose focus stays in a text field: the type-ahead, the people
// and group pickers and the observer picker. Assistive tech follows the row only through the
// field's `aria-activedescendant`, so every option needs an id.

/**
 * Highlight option [index] of [list] and point [field] at it; null, or past the end, highlights none.
 * [scroll] only when the keyboard moved it: scrollIntoView scrolls every scrollable ancestor.
 */
export function markActive(list, field, index, { scroll = false } = {}) {
  const rows = list.querySelectorAll('[role="option"]');
  rows.forEach((row, i) => {
    row.classList.toggle("active", i === index);
    row.setAttribute("aria-selected", String(i === index));
  });
  const row = index == null ? null : rows[index];
  if (!row) { field.removeAttribute("aria-activedescendant"); return; }
  field.setAttribute("aria-activedescendant", row.id);
  if (scroll) row.scrollIntoView({ block: "nearest" });
}

/** Where a move of [delta] lands from [index] (null for nowhere yet) in [len] rows, wrapping; null for no rows. */
export function wrapIndex(index, len, delta) {
  if (!len) return null;
  if (index == null) return delta > 0 ? 0 : len - 1;
  return (index + delta + len) % len;
}
