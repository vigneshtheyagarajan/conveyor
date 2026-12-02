// Module resolution hooks that make the "pg" package impossible to find, as for a user who
// didn't install it. Every attempt is reported on the port passed to initialize().
let port;
export function initialize(data) {
  port = data.port;
}
export async function resolve(specifier, context, next) {
  if (specifier === "pg" || specifier.startsWith("pg/")) {
    port.postMessage(specifier);
    throw Object.assign(new Error(`Cannot find package '${specifier}' imported from ${context.parentURL}`), { code: "ERR_MODULE_NOT_FOUND" });
  }
  return next(specifier, context);
}
