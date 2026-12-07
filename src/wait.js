// Waits between retries in slices of at most 3 s, sending a group heartbeat after each slice so a long backoff does not
// get the consumer evicted, and gives up at once when the connector is stopping.
import { StoppingError } from "./sink.js";

export function waiter(signal, heartbeat, sliceMs = 3000) {
  return async (ms) => {
    let left = ms;
    do {
      if (signal.aborted) throw new StoppingError("stopping");
      const slice = Math.min(left, sliceMs);
      await new Promise((resolve) => {
        const onAbort = () => (clearTimeout(timer), resolve());
        const timer = setTimeout(() => (signal.removeEventListener("abort", onAbort), resolve()), slice);
        signal.addEventListener("abort", onAbort, { once: true });
      });
      left -= slice;
      await heartbeat();
    } while (left > 0);
    if (signal.aborted) throw new StoppingError("stopping");
  };
}
