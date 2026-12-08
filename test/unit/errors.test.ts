import { describe, expect, it } from "vitest";
import {
  ConflictError,
  ConveyorError,
  ForbiddenError,
  LeaseLostError,
  NotFoundError,
  QueuePausedError,
  RateLimitedError,
  UnauthorizedError,
  UnrecoverableError,
  ValidationError,
} from "../../src/core/errors.js";

describe("errors", () => {
  it.each([
    [new ValidationError("bad"), "validation_error", "ValidationError", "bad"],
    [new NotFoundError("gone"), "not_found", "NotFoundError", "gone"],
    [new ConflictError("clash"), "conflict", "ConflictError", "clash"],
    [new LeaseLostError("j1"), "lease_lost", "LeaseLostError", "lease for job j1 is no longer held"],
    [new UnauthorizedError(), "unauthorized", "UnauthorizedError", "missing or invalid API token"],
    [new ForbiddenError(), "forbidden", "ForbiddenError", "token does not have the required scope"],
    [new QueuePausedError("q"), "queue_paused", "QueuePausedError", "queue q is paused"],
  ])("%s has code %s", (err, code, name, message) => {
    expect(err).toBeInstanceOf(ConveyorError);
    expect(err).toBeInstanceOf(Error);
    expect(err.code).toBe(code);
    expect(err.name).toBe(name);
    expect(err.message).toBe(message);
  });

  it("RateLimitedError is rate_limited, naming the limit, its rate and when to try again (the 429's body)", () => {
    const e = new RateLimitedError("jobLogReadsPerSecond", 50, 20);
    expect(e).toBeInstanceOf(ConveyorError);
    expect([e.code, e.name, e.message]).toEqual(["rate_limited", "RateLimitedError", "too many requests: jobLogReadsPerSecond is 50 a second per tenant; try again in 20 ms"]);
    expect(e.details()).toEqual({ limit: "jobLogReadsPerSecond", perSecond: 50, retryAfterMs: 20 });
  });

  it("allows custom messages for auth errors", () => {
    expect(new UnauthorizedError("nope").message).toBe("nope");
    expect(new ForbiddenError("token lacks scope admin").message).toBe("token lacks scope admin");
  });

  it("UnrecoverableError is a plain Error, not a ConveyorError", () => {
    const e = new UnrecoverableError("give up");
    expect(e).toBeInstanceOf(Error);
    expect(e).not.toBeInstanceOf(ConveyorError);
    expect(e.name).toBe("UnrecoverableError");
    expect(e.message).toBe("give up");
  });
});
