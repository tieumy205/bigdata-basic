// Use an installed Playwright and Chromium. Both pages come from the same completed run.
const { chromium } = require('playwright');
const fs = require('node:fs');
const path = require('node:path');

async function main() {
  const result = JSON.parse(fs.readFileSync(process.argv[2], 'utf8'));
  const run = result.runs.find(r => r.workers === 3 && r.verified);
  if (!run) throw new Error('No verified 3-worker run in the benchmark');
  const browser = await chromium.launch({ executablePath: process.env.CHROMIUM_PATH || undefined });
  try {
    const page = await browser.newPage({ viewport: { width: 1600, height: 1000 } });
    const base = 'http://127.0.0.1:18081';
    for (const tab of ['executors', 'stages']) {
      const response = await page.goto(base + '/history/' + run.app_id + '/' + tab + '/');
      if (!response.ok()) throw new Error('History Server returned ' + response.status());
      await page.waitForFunction((tab) => {
        const body = document.body.innerText;
        if (tab === 'stages') {
          return body.includes('Completed Stages') && document.querySelectorAll('tbody tr').length > 0;
        }
        const ids = Array.from(document.querySelectorAll('tbody tr td:first-child'), td => td.innerText.trim());
        return ids.includes('driver') && ids.filter(id => /^\d+$/.test(id)).length === 3;
      }, tab);
      const target = path.resolve(__dirname, '../../docs/report/assets', 'standalone-' + result.months + 'm-' + tab + '.png');
      await page.screenshot({ path: target, clip: { x: 0, y: 0, width: 1600, height: tab === 'executors' ? 720 : 560 } });
      console.log(target, run.app_id);
    }
  } finally {
    await browser.close();
  }
}
main().catch(err => { console.error(err); process.exitCode = 1; });
