// Test-only: pi maps the "@earendil-works/pi-ai" root to its compat view when it
// loads extensions. Reproduce that mapping so `node --test` resolves
// getApiProvider the same way.
import { register } from "node:module";
register("data:text/javascript," + encodeURIComponent(`
export async function resolve(specifier, context, next) {
  if (specifier === "@earendil-works/pi-ai") return next("@earendil-works/pi-ai/compat", context);
  return next(specifier, context);
}`));
