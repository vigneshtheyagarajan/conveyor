// Worker-thread entry for quota-thread.ts: registers tsx in this thread so the TypeScript
// sources (with their .js import specifiers) load, then runs the real thread code.
import { register } from "tsx/esm/api";

register();
await import("./quota-thread.ts");
