import { useEffect, useRef, useState } from "react";
import { useLocation, useOutletContext } from "react-router-dom";
import { request } from "./request.js";

function useFetchedResource(path, live) {
  const [resource, setResource] = useState({ path: null, value: null, error: "" });
  useEffect(() => {
    let active = true;
    let timer;
    setResource({ path, value: null, error: "" });
    async function refresh() {
      try {
        const result = await request(path);
        if (active) setResource({ path, value: result, error: "" });
      } catch (failure) {
        if (active) setResource((current) => ({ ...current, error: failure.message }));
      }
      if (active && live) timer = setTimeout(refresh, 2000);
    }
    refresh();
    return () => { active = false; clearTimeout(timer); };
  }, [path, live]);
  // Effects run after rendering. Never expose another URL's record in that gap.
  return resource.path === path ? resource : { value: null, error: "" };
}

export function useResource(path) {
  const { value, error } = useFetchedResource(path, false);
  return { items: value, error };
}

export function useLiveResource(path) {
  return useFetchedResource(path, true);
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
