name = "moonbitstack/moontask"

version = "0.3.9"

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
  "moonbitstack/moonjson@0.5.5",
  "moonbitstack/moonbase@0.6.0",
  "moonbitlang/async@0.22.11",
  "moonbitstack/moonhttp@0.17.0",
  "moonbitstack/moonward@0.3.6",
  "moonbitstack/moonstate@0.2.10",
  "moonbitstack/moonast@0.3.3",
  "moonbitlang/parser@0.4.9",
  "moonbitstack/moonasgi@0.14.2",
  "moonbitstack/moonredis@0.3.4",
  "moonbitstack/moondb@0.4.6",
  "moonbitstack/moondi@0.1.1",
  "moonbitstack/moontest@0.1.3",
}
