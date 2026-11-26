const numericTypes = new Set(["int2", "int4", "int8", "numeric", "float4", "float8", "oid", "money"]);

export function isNumeric(type) {
  return numericTypes.has(type);
}

export function resultValue(value, type) {
  const text = String(value);
  if (!isNumeric(type)) return text;
  // PostgreSQL numeric values arrive as text. Never round them through JS Number.
  return text.replace(/^([+-]?)(\d+)(\.\d+)?$/, (_, sign, integer, fraction = "") =>
    sign + integer.replace(/\B(?=(\d{3})+(?!\d))/g, ",") + fraction);
}
