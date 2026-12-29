name = "moonbitstack/moontask"

version = "0.6.0"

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
  "moonbitstack/moondate@0.4.0",
  "moonbitstack/moonjson@0.7.0",
  "moonbitstack/moonbase@0.8.0",
  "moonbitlang/async@0.22.11",
  "moonbitstack/moonhttp@0.19.1",
  "moonbitstack/moonward@0.4.2",
  "moonbitstack/moonstate@0.3.2",
  "moonbitstack/moonast@0.5.0",
  "moonbitlang/parser@0.4.9",
  "moonbitstack/moonasgi@0.15.4",
  "moonbitstack/moonredis@0.4.3",
  "moonbitstack/moondb@0.6.0",
  "moonbitstack/moondi@0.2.1",
  "moonbitstack/moontest@0.2.3",
  "moonbitstack/moonknob@0.5.0",
  "moonbitstack/moontel@0.5.1",
  "moonbitstack/moonp8s@0.4.1",
}
