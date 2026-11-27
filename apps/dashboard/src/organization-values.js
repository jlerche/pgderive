export function organizationSlug(name) {
  return name.normalize("NFKD").replace(/[\u0300-\u036f]/g, "").toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-+|-+$/g, "").slice(0, 63).replace(/-+$/g, "");
}
export function canManage(role) { return ["owner", "admin"].includes(role); }
export function organizationUrl(slug) { return `/org/${encodeURIComponent(slug)}`; }

export async function loadOrganizationList(session, key, load, publish) {
  if (!key || session.current !== key) return null;
  const items = await load();
  if (session.current !== key) return null;
  publish(items);
  return items;
}
