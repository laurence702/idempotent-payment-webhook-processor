import http from "k6/http";
import crypto from "k6/crypto";
import { check } from "k6";
import { SharedArray } from "k6/data";
import exec from "k6/execution";

const EVENTS_FILE = __ENV.EVENTS_FILE;
const TARGET_URL = __ENV.TARGET_URL || "http://127.0.0.1:8000/webhooks/stripe";
const SECRET = __ENV.WEBHOOK_SECRET;

if (!EVENTS_FILE) {
  throw new Error("EVENTS_FILE env var is required (path to generator events.jsonl)");
}
if (!SECRET) {
  throw new Error("WEBHOOK_SECRET env var is required");
}

const events = new SharedArray("events", () =>
  open(EVENTS_FILE)
    .trim()
    .split("\n")
    .map((line) => JSON.parse(line))
);

export const options = {
  scenarios: {
    ramp: {
      executor: "ramping-arrival-rate",
      startRate: Number(__ENV.START_RPS || 25),
      timeUnit: "1s",
      preAllocatedVUs: Number(__ENV.PRE_VUS || 50),
      maxVUs: Number(__ENV.MAX_VUS || 250),
      stages: [
        { target: Number(__ENV.STAGE1_RPS || 50), duration: __ENV.STAGE_DUR || "10s" },
        { target: Number(__ENV.STAGE2_RPS || 100), duration: __ENV.STAGE_DUR || "10s" },
        { target: Number(__ENV.STAGE3_RPS || 200), duration: __ENV.STAGE_DUR || "10s" },
        { target: Number(__ENV.STAGE4_RPS || 400), duration: __ENV.STAGE_DUR || "10s" },
      ],
    },
  },
  thresholds: {
    http_req_failed: ["rate<0.01"],
    http_req_duration: ["p(95)<200"],
  },
};

export default function () {
  const idx = exec.scenario.iterationInTest;
  if (idx >= events.length) {
    throw new Error(`exhausted unique events (${idx} >= ${events.length})`);
  }
  const body = events[idx].body;
  const ts = Math.floor(Date.now() / 1000);
  const sig = crypto.hmac("sha256", SECRET, `${ts}.${body}`, "hex");

  const res = http.post(TARGET_URL, body, {
    headers: {
      "Content-Type": "application/json",
      "Stripe-Signature": `t=${ts},v1=${sig}`,
    },
  });

  check(res, {
    "status is 200": (r) => r.status === 200,
  });
}
