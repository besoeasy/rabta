export const selectContents = (el) => {
  if (!el) return;
  const range = document.createRange();
  range.selectNodeContents(el);
  const selection = getSelection();
  if (!selection) return;
  selection.removeAllRanges();
  selection.addRange(range);
};

/**
 * Copy text, falling back to selecting `fallbackEl` (or a hidden textarea)
 * when the clipboard API is unavailable on insecure contexts.
 * Resolves to 'copied', 'selected' or 'failed'.
 */
export async function copyText(text, fallbackEl) {
  try {
    await navigator.clipboard.writeText(text);
    return 'copied';
  } catch {
    if (fallbackEl) {
      selectContents(fallbackEl);
      return 'selected';
    }
    const field = document.createElement('textarea');
    field.value = text;
    field.readOnly = true;
    field.style.position = 'fixed';
    field.style.opacity = '0';
    document.body.appendChild(field);
    field.select();
    const copied = document.execCommand('copy');
    field.remove();
    return copied ? 'copied' : 'failed';
  }
}
