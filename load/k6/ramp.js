// S9, not written yet: unique events at a ramping arrival rate to find this machine's saturation.
// Events are signed at send time so the timestamp tolerance does not expire mid-run. Report the
// first stage where p95 or the error rate crosses the threshold, with CPUs and memory, and do
// not extrapolate past it. A non-zero dropped_iterations means k6 was the limit.
