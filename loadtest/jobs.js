import http from "k6/http";
import { check, sleep } from "k6";
import { Counter, Trend } from "k6/metrics";

const accepted = new Counter("jobs_accepted");
const completed = new Counter("jobs_completed");
const completion = new Trend("job_completion_duration", true);
const baseURL = __ENV.BASE_URL || "http://127.0.0.1:8080";
const key = __ENV.TASKFORGE_API_KEY;
if (!key) throw new Error("TASKFORGE_API_KEY is required");
const headers = { Authorization: "Bearer " + key, "Content-Type": "application/json" };

export const options = {
  scenarios: {
    jobs: { executor: "shared-iterations", vus: Number(__ENV.VUS || 10),
      iterations: Number(__ENV.JOBS || 200), maxDuration: "3m" },
  },
  thresholds: {
    http_req_failed: ["rate<0.01"],
    checks: ["rate>0.99"],
    job_completion_duration: ["p(95)<5000"],
    jobs_completed: ["count>=" + Number(__ENV.JOBS || 200)],
  },
};

export default function () {
  const start = Date.now();
  const response = http.post(baseURL + "/jobs", JSON.stringify({
    type: "generate_report",
    payload: { report_name: "load-" + __VU + "-" + __ITER + "-" + start },
    max_attempts: 3, timeout_seconds: 30,
  }), { headers, tags: { name: "POST /jobs" } });
  if (!check(response, { "accepted": r => r.status === 202 })) return;
  accepted.add(1);
  const id = response.json("id");
  for (let i = 0; i < 150; i++) {
    sleep(0.1);
    const result = http.get(baseURL + "/jobs/" + id, { headers, tags: { name: "GET /jobs/:id" } });
    if (result.status !== 200) continue;
    const status = result.json("status");
    if (status === "completed") {
      completed.add(1);
      completion.add(Date.now() - start);
      check(result, { "completed": () => true });
      return;
    }
    if (status === "failed") break;
  }
  check(null, { "completed": () => false });
}

export function handleSummary(data) {
  return { stdout: JSON.stringify(data.metrics, null, 2), "/results/summary.json": JSON.stringify(data, null, 2) };
}
