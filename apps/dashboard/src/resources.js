import { useEffect, useRef, useState } from "react";
import { useLocation, useOutletContext } from "react-router-dom";
import { request } from "./request.js";

function useFetchedResource(path, intervalMs) {
  const [resource, setResource] = useState({ path: null, value: null, error: "" });
  useEffect(() => {
    let active = true;
    let timer;
    setResource({ path, value: null, error: "" });
    async function refresh() {
      const requestedAt = performance.now();
      try {
        const result = await request(path);
        if (active) setResource({ path, value: result, error: "", requestedAt, receivedAt: performance.now() });
      } catch (failure) {
        if (active) setResource((current) => ({ ...current, error: failure.message }));
      }
      if (active && intervalMs) timer = setTimeout(refresh, intervalMs);
    }
    refresh();
    return () => { active = false; clearTimeout(timer); };
  }, [path, intervalMs]);
  // Effects run after rendering. Never expose another URL's record in that gap.
  return resource.path === path ? resource : { value: null, error: "" };
}

export function useResource(path) {
  const { value, error } = useFetchedResource(path, false);
  return { items: value, error };
}

export function useLiveResource(path, intervalMs = 2000) {
  return useFetchedResource(path, intervalMs);
}

export function useMounted() {
  const mounted = useRef(true);
  useEffect(() => {
    mounted.current = true;
    return () => { mounted.current = false; };
  }, []);
  return mounted;
}

export function useDetailName(name) {
  const { setDetail } = useOutletContext();
  const { pathname } = useLocation();
  useEffect(() => {
    if (name) setDetail({ pathname, name });
    else setDetail((current) => current?.pathname === pathname ? null : current);
    return () => setDetail((current) => current?.pathname === pathname ? null : current);
  }, [name, pathname, setDetail]);
}

export function useObservationClock() {
  const [now, setNow] = useState(() => performance.now());
  useEffect(() => {
    const timer = setInterval(() => setNow(performance.now()), 1000);
    return () => clearInterval(timer);
  }, []);
  return now;
}
