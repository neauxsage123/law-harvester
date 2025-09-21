function toggleAllChecks(master) {
  const boxes = document.querySelectorAll('input[type="checkbox"][name="ids"]');
  for (const b of boxes) { b.checked = master.checked; }
}
