import http from "k6/http";
import crypto from "k6/crypto";
import { check } from "k6";
import { SharedArray } from "k6/data";
import exec from "k6/execution";

const EVENTS_FILE = __ENV.EVENTS_FILE;
const TARGET_URL = __ENV.TARGET_URL || "http://127.0.0.1:8000/webhooks/stripe";
const SECRET = __ENV.WEBHOOK_SECRET;
const TOTAL_ITERATIONS = Number(__ENV.TOTAL_REQUESTS || 10000);
const RATE = Number(__ENV.RPS || 500);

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

// Open-model arrival rate capped by maxDuration; run enough time for TOTAL_REQUESTS at RATE.
const durationSeconds = Math.ceil(TOTAL_ITERATIONS / RATE) + 5;

export const options = {
  scenarios: {
    duplicates: {
      executor: "constant-arrival-rate",
      rate: RATE,
      timeUnit: "1s",
      duration: `${durationSeconds}s`,
      preAllocatedVUs: Number(__ENV.PRE_VUS || 100),
      maxVUs: Number(__ENV.MAX_VUS || 400),
    },
  },
  thresholds: {
    http_req_failed: ["rate==0"],
    http_req_duration: ["p(95)<200"],
  },
};

export default function () {
  const idx = exec.scenario.iterationInTest % events.length;
  const item = events[idx];
  const ts = Math.floor(Date.now() / 1000);
  const sig = crypto.hmac("sha256", SECRET, `${ts}.${item.body}`, "hex");

  const res = http.post(TARGET_URL, item.body, {
    headers: {
      "Content-Type": "application/json",
      "Stripe-Signature": `t=${ts},v1=${sig}`,
    },
  });

  if (item.kind === "malformed") {
    check(res, { "malformed is 400": (r) => r.status === 400 });
  } else if (item.kind === "conflict") {
    check(res, { "conflict is 409": (r) => r.status === 409 });
  } else {
    check(res, { "valid is 200": (r) => r.status === 200 });
  }
}
