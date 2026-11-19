// Turns one phase's output into `PASS name` / `FAIL name: message` lines.
//   node report.mjs <phase> <jsonl report or -> <phase log> <exit code>
// unit and integration read the JSON lines the patched tests/test.js writes; simulate reads its log.
import fs from 'fs'

const [phase, reportFile, logFile, code] = process.argv.slice(2)
const log = fs.existsSync(logFile) ? fs.readFileSync(logFile, 'utf8') : ''
const out = []
const one = x => String(x || '').replace(/\s+/g, ' ').trim().slice(0, 400)

if (phase === 'simulate') {
  const failed = [...log.matchAll(/⛔️ SEED=(\d+) \(([^)]+)\)\n((?: {2}.*\n?)*)/g)]
  failed.forEach(m => out.push('FAIL [simulate] SEED=' + m[1] + ' (' + m[2] + '): ' + one(m[3].split('\n')[0])))
  const ok = log.match(/🎉 (\d+) seeds/)
  ok && out.push('PASS [simulate] ' + ok[1] + ' seeds')
  !ok && !failed.length && out.push('FAIL [simulate] (process): exit ' + code + ' with no result, see the log')
} else {
  const lines = fs.existsSync(reportFile) ? fs.readFileSync(reportFile, 'utf8').split('\n').filter(Boolean).map(x => JSON.parse(x)) : []
  for (const x of lines) {
    const name = '[' + phase + '] ' + x.line + ' ' + x.name
    x.status === 'pass'
      ? out.push('PASS ' + name)
      : out.push('FAIL ' + name + ': ' + (
        x.status === 'hung' ? 'still running when the phase timed out'
        : x.status === 'unfinished' ? 'never finished' + (x.message ? ' (' + one(x.message) + ')' : '')
        : one(x.message)
      ))
  }
  const summary = /🎉|⚠️ \d+ of \d+ failed|Not all tests were run|ignored test/.test(log)
  !summary && out.push('FAIL [' + phase + '] (process): exit ' + code + ' before the summary' + (+code === 124 ? ' (timed out)' : '') + ', see the log')
  const strays = (log.match(/Stray error outside a test/g) || []).length
  strays && out.push('NOTE [' + phase + '] ' + strays + ' stray error(s) outside a test, see the log')
}

process.stdout.write(out.join('\n') + (out.length ? '\n' : ''))
