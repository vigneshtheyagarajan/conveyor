// Creates the rich SQLite source (rich-source.ts) at argv[2] and prints what was made, as JSON.
import { richSource } from "./rich-source.js";

const made = await richSource(process.argv[2]!);
process.stdout.write(JSON.stringify({ flowId: made.flow.id, scheduleId: made.schedule.id, runningId: made.running.id, nextRunAt: made.schedule.nextRunAt, waitingId: made.waiting.id, delayedId: made.delayed.id }) + "\n");
