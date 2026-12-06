name = "moonbitstack/moontask"

version = "0.3.0"

readme = "README.md"

repository = "https://github.com/moonbitstack/moontask"

license = "Apache-2.0"

keywords = [
  "task-queue",
  "job-queue",
  "queue",
  "worker",
  "celery",
  "scheduler",
  "cron",
  "crontab",
  "schedule",
  "retry",
  "backoff",
  "prefetch",
  "workflow",
  "canvas",
  "chain",
  "group",
  "chord",
  "dag",
  "beat",
  "periodic",
  "background-jobs",
  "distributed",
  "moonbit",
]

description = "Task queues and schedules for MoonBit: workers, retries, periodic beats, and the chain, group and chord canvas, with Redis, SQL, and ASGI admin subpackages."

source = "src"

import {
  "moonbitstack/moondate@0.2.2",
  "moonbitstack/moonjson@0.5.2",
  "moonbitstack/moonbase@0.5.2",
  "moonbitlang/async@0.22.11",
  "moonbitstack/moonstate@0.2.3",
  "moonbitstack/moonast@0.3.3",
  "moonbitlang/parser@0.4.9",
  "moonbitstack/moonasgi@0.13.0",
  "moonbitstack/moonredis@0.3.0",
  "moonbitstack/moondb@0.3.3",
}
