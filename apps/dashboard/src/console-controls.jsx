import React, { useEffect, useId, useRef, useState } from "react";
import { Check, ChevronDown, Copy, Info } from "lucide-react";
import { Link } from "react-router-dom";
import { relativeTime } from "./operational-values.js";

export function Wordmark({ to = "/" }) {
  return <Link className="wordmark" to={to}><span className="pgderive-mark" aria-hidden="true"><i /><i /><i /></span>Pgderive</Link>;
}

export function InfoTip({ label, children }) {
  const id = useId();
  const [position, setPosition] = useState(null);
  function show(event) {
    const anchor = event.currentTarget.getBoundingClientRect();
    const width = Math.min(230, innerWidth - 16);
    const left = Math.max(8, Math.min(anchor.left, innerWidth - width - 8));
    setPosition({ left, width, ...(anchor.bottom + 135 < innerHeight
      ? { top: anchor.bottom } : { bottom: innerHeight - anchor.top }) });
  }
  return <span className="info-tip" onPointerEnter={show} onPointerLeave={() => setPosition(null)}>
    <button type="button" className="icon-button" aria-label={label} aria-describedby={id}
      onClick={show} onFocus={show} onBlur={() => setPosition(null)} onKeyDown={(event) => {
        if (event.key === "Escape" && position) { event.preventDefault(); setPosition(null); }
      }}><Info /></button>
    <span className={position ? "info-content" : "sr-only"} id={id} role="tooltip" style={position ?? undefined}>{children}</span>
  </span>;
}

export function closeDisclosure(event) {
  const details = event.currentTarget.closest("details");
  if (!details) return;
  details.open = false;
  details.querySelector("summary")?.focus();
}

export function Disclosure({ label, children, className = "", icon: Icon, iconOnly = false, accessibleLabel, onTriggerKeyDown }) {
  return <details className={"console-disclosure " + className} onBlur={(event) => {
    if (!event.currentTarget.contains(event.relatedTarget)) event.currentTarget.open = false;
  }} onKeyDown={(event) => {
    if (event.key === "Escape" && event.currentTarget.open) {
      event.preventDefault();
      closeDisclosure(event);
    }
  }}>
    <summary onKeyDown={onTriggerKeyDown} className={"button secondary" + (iconOnly ? " icon-button" : "")} aria-label={accessibleLabel || (iconOnly ? label : undefined)}>
      {Icon && <Icon />}{!iconOnly && <>{label}<ChevronDown /></>}
    </summary>
    <div className="disclosure-options">{children}</div>
  </details>;
}

export function ChoiceField({ label, name, value, options, onChange, placeholder = "Choose an option", disabled = false }) {
  const choice = options.find((option) => option.value === value);
  function focusOptions(event) {
    if (event.key !== "ArrowDown" && event.key !== "ArrowUp") return;
    const details = event.currentTarget.closest("details");
    if (!details) return;
    event.preventDefault();
    details.open = true;
    const buttons = details.querySelectorAll(".disclosure-options button");
    buttons[event.key === "ArrowDown" ? 0 : buttons.length - 1]?.focus();
  }
  return <div className="choice-field">
    <span>{label}</span>
    {name && <input type="hidden" name={name} value={choice?.value ?? ""} />}
    {disabled || !options.length ? <button type="button" className="secondary choice-disabled" disabled>{choice?.label ?? placeholder}<ChevronDown /></button>
      : <Disclosure label={choice?.label ?? placeholder} accessibleLabel={label + ": " + (choice?.label ?? placeholder)} className="choice-menu" onTriggerKeyDown={focusOptions}>
        <div role="group" aria-label={label} onKeyDown={(event) => {
          if (event.key !== "ArrowDown" && event.key !== "ArrowUp") return;
          event.preventDefault();
          const buttons = Array.from(event.currentTarget.querySelectorAll("button"));
          const index = buttons.indexOf(document.activeElement);
          buttons[(index + (event.key === "ArrowDown" ? 1 : -1) + buttons.length) % buttons.length]?.focus();
        }}>
          {options.map((option) => <button key={option.value} type="button" className="secondary" aria-pressed={option.value === value}
            onClick={(event) => { closeDisclosure(event); onChange(option.value); }}><span>{option.label}</span>{option.value === value && <Check />}</button>)}
        </div>
      </Disclosure>}
  </div>;
}

export function CopyButton({ value, label }) {
  const [status, setStatus] = useState("");
  const timer = useRef(null);
  const mounted = useRef(true);
  useEffect(() => {
    mounted.current = true;
    return () => { mounted.current = false; clearTimeout(timer.current); };
  }, []);
  async function copy() {
    try {
      await navigator.clipboard.writeText(value);
      if (!mounted.current) return;
      clearTimeout(timer.current);
      setStatus("Copied");
      timer.current = setTimeout(() => setStatus(""), 1500);
    } catch {
      if (!mounted.current) return;
      clearTimeout(timer.current);
      setStatus("Could not copy");
    }
  }
  return <><button type="button" className="secondary icon-button" aria-label={label} title={status || label} onClick={copy}>
    {status === "Copied" ? <Check /> : <Copy />}
  </button><span className={status === "Could not copy" ? "field-help" : "sr-only"} role="status">{status}</span></>;
}

export function RelativeTime({ value, now = Date.now() }) {
  const date = new Date(value);
  if (!value || Number.isNaN(date.getTime())) return <span className="muted">—</span>;
  return <time dateTime={value} title={date.toLocaleString()}>{relativeTime(date.getTime(), now)}</time>;
}

export function byteSize(value) {
  if (value == null || value === "") return "—";
  const bytes = Number(value);
  if (!Number.isFinite(bytes) || bytes < 0) return "—";
  const units = ["B", "KB", "MB", "GB", "TB", "PB"];
  const index = bytes < 1024 ? 0 : Math.min(Math.floor(Math.log(bytes) / Math.log(1024)), units.length - 1);
  return new Intl.NumberFormat(undefined, { maximumFractionDigits: index ? 1 : 0 }).format(bytes / 1024 ** index) + " " + units[index];
}
