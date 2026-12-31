name = "moonbitstack/moontask"

version = "0.6.2"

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
  "airflow",
  "argo",
  "quartz",
  "flower",
]

description = "Task queues and schedules for MoonBit: workers, retries, periodic beats, and the chain, group and chord canvas, with Redis, SQL, and ASGI admin subpackages."

source = "src"

import {
  "moonbitstack/moondate@0.6.1",
  "moonbitstack/moonjson@0.8.1",
  "moonbitstack/moonbase@0.9.0",
  "moonbitlang/async@0.22.11",
  "moonbitstack/moonhttp@0.20.1",
  "moonbitstack/moonward@0.5.1",
  "moonbitstack/moonstate@0.5.1",
  "moonbitstack/moonast@0.6.1",
  "moonbitlang/parser@0.4.9",
  "moonbitstack/moonasgi@0.16.2",
  "moonbitstack/moonredis@0.5.1",
  "moonbitstack/moondb@0.6.1",
  "moonbitstack/moondi@0.3.1",
  "moonbitstack/moontest@0.3.1",
  "moonbitstack/moonknob@0.5.1",
  "moonbitstack/moontel@0.6.2",
  "moonbitstack/moonp8s@0.5.2",
}
