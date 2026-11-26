import { useEffect, useRef, useState } from "react";
import { request } from "./request.js";

export function useResource(path) {
  const [items, setItems] = useState(null);
  const [error, setError] = useState("");
  useEffect(() => {
    let active = true;
    setItems(null);
    setError("");
    request(path).then((result) => {
      if (active) setItems(result);
    }).catch((failure) => {
      if (active) setError(failure.message);
    });
    return () => { active = false; };
  }, [path]);
  return { items, error };
}


export function useLiveResource(path) {
  const [value, setValue] = useState(null);
  const [error, setError] = useState("");
  useEffect(() => {
    let active = true;
    let timer;
    setValue(null); setError("");
    async function refresh() {
      try {
        const result = await request(path);
        if (active) { setValue(result); setError(""); }
      } catch (failure) { if (active) setError(failure.message); }
      if (active) timer = setTimeout(refresh, 2000);
    }
    refresh();
    return () => { active = false; clearTimeout(timer); };
  }, [path]);
  return { value, error };
}


export function useMounted() {
  const mounted = useRef(true);
  useEffect(() => {
    mounted.current = true;
    return () => { mounted.current = false; };
  }, []);
  return mounted;
}
