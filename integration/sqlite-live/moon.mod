name = "moonbitstack/moontask-sqlite-live"

version = "0.1.0"

readme = "README.md"

repository = "https://github.com/moonbitstack/moontask"

license = "Apache-2.0"

description = "A live check that the SQL store and the run records work against a real SQLite database, with a real worker running a real flow."

source = "src"

import {
  "moonbitstack/moontask@0.3.7",
  "moonbitstack/moondb@0.4.3",
  "moonbitstack/moonsqlite@0.4.5",
  "moonbitlang/async@0.22.11",
}
