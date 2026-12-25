// The same as examples/python, on Node. Lambda has no SnapStart for Node; a fork does not care.
import { existsSync, writeFileSync } from "node:fs";
import { randomUUID } from "node:crypto";

const started = Date.now();
let served = 0;

export const handler = async (event, context) => {
  served += 1;
  const left = existsSync("/tmp/left-behind");
  writeFileSync("/tmp/left-behind", JSON.stringify(event));
  console.log("event:", JSON.stringify(event));
  return {
    hello: event.name ?? "world",
    served,
    found_left_behind: left,
    uuid4: randomUUID(),
    random: Math.random(),
    started_s_ago: (Date.now() - started) / 1000,
    remaining_ms: context.getRemainingTimeInMillis(),
    request_id: context.awsRequestId,
  };
};
