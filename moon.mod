name = "moonbitstack/moontask"

version = "0.3.7"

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
  "moonbitstack/moondate@0.2.3",
  "moonbitstack/moonjson@0.5.3",
  "moonbitstack/moonbase@0.5.3",
  "moonbitlang/async@0.22.11",
  "moonbitstack/moonhttp@0.16.3",
  "moonbitstack/moonward@0.3.3",
  "moonbitstack/moonstate@0.2.5",
  "moonbitstack/moonast@0.3.3",
  "moonbitlang/parser@0.4.9",
  "moonbitstack/moonasgi@0.13.4",
  "moonbitstack/moonredis@0.3.2",
  "moonbitstack/moondb@0.4.3",
  "moonbitstack/moondi@0.0.4",
  "moonbitstack/moontest@0.0.4",
}
