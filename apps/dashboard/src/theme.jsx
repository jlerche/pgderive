import React, { useSyncExternalStore } from "react";
import { Monitor, Moon, Sun } from "lucide-react";
import { closeDisclosure, Disclosure } from "./console-controls.jsx";

const storageKey = "pgderive-theme";
const root = document.documentElement;
const system = window.matchMedia("(prefers-color-scheme: dark)");
const options = [["light", "Light", Sun], ["dark", "Dark", Moon], ["system", "System", Monitor]];
let preference = "light";
const listeners = new Set();
try {
  const stored = localStorage.getItem(storageKey);
  if (options.some(([value]) => value === stored)) preference = stored;
} catch {
  // Keep the default when storage is unavailable.
}
function applyTheme() {
  root.dataset.theme = preference === "system" ? (system.matches ? "dark" : "light") : preference;
}
applyTheme();
system.addEventListener("change", applyTheme);

function subscribe(listener) {
  listeners.add(listener);
  return () => listeners.delete(listener);
}
function currentPreference() { return preference; }

function changeTheme(value) {
  preference = value;
  applyTheme();
  for (const listener of listeners) listener();
  try { localStorage.setItem(storageKey, value); } catch { /* Keep the in-page choice. */ }
}

function ThemeOptions() {
  const theme = useSyncExternalStore(subscribe, currentPreference);
  return <div className="theme-options" role="group" aria-label="Appearance">
    {options.map(([value, label, Icon]) => <button key={value} type="button" className="secondary" aria-pressed={theme === value} onClick={(event) => { changeTheme(value); closeDisclosure(event); }}><Icon />{label}</button>)}
  </div>;
}

export function ThemeSelect() {
  const theme = useSyncExternalStore(subscribe, currentPreference);
  const [, label, Icon] = options.find(([value]) => value === theme);
  return <Disclosure label={"Appearance (" + label + ")"} icon={Icon} iconOnly className="appearance-picker"><ThemeOptions /></Disclosure>;
}
