import React, { useState } from "react";

const storageKey = "pgderive-theme";
const root = document.documentElement;

try {
  if (localStorage.getItem(storageKey) === "dark") root.dataset.theme = "dark";
} catch {
  // The default theme works when storage is unavailable.
}

export function ThemeSelect() {
  const [theme, setTheme] = useState(root.dataset.theme === "dark" ? "dark" : "light");

  function changeTheme(event) {
    const value = event.target.value;
    root.dataset.theme = value;
    setTheme(value);
    try {
      localStorage.setItem(storageKey, value);
    } catch {
      // Keep the selection for the current page.
    }
  }

  return <label className="theme-select">Appearance
    <select value={theme} onChange={changeTheme}>
      <option value="light">Light</option>
      <option value="dark">Dark</option>
    </select>
  </label>;
}
