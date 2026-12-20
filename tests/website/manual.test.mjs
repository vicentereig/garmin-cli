import assert from "node:assert/strict";
import { fileURLToPath } from "node:url";
import { after, before, test } from "node:test";
import { chromium } from "playwright";

const site = "https://oss.vicente.services/garmin-cli/";
const root = new URL("../../website/", import.meta.url);
let browser;
before(async () => { browser = await chromium.launch(); });
after(async () => { await browser?.close(); });

async function openManual(t, width, reducedMotion = "reduce") {
  const page = await browser.newPage({ viewport: { width, height: 900 }, reducedMotion });
  page.setDefaultTimeout(3000);
  const errors = [];
  page.on("pageerror", error => errors.push(error.message));
  page.on("requestfailed", request => errors.push(request.url()));
  t.after(async () => {
    await page.close();
    assert.deepEqual(errors, []);
  });
  await page.route("**/*", route => {
    const url = new URL(route.request().url());
    if (!url.href.startsWith(site)) return route.abort();
    const relative = url.pathname.slice(new URL(site).pathname.length) || "index.html";
    return route.fulfill({ path: fileURLToPath(new URL(relative, root)) });
  });
  await page.goto(site);
  await page.evaluate(() => {
    navigator.clipboard.writeText = async value => { window.copied = value; };
    return document.fonts.ready;
  });
  return page;
}

for (const width of [320, 390, 550, 901, 1280]) {
  test(`artwork, social tags and all panels at ${width}px`, async t => {
    const page = await openManual(t, width);
    const art = page.locator(".hero img");
    assert.equal(await art.evaluate(img => img.naturalWidth), 1254);
    const image = await art.boundingBox();
    const title = await page.getByRole("heading", { level: 1 }).boundingBox();
    if (width < 800) assert.ok(image.y > title.y + title.height);
    else assert.ok(image.x >= title.x + title.width);

    assert.equal(await page.locator('[rel="canonical"]').getAttribute("href"), site);
    assert.equal(await page.locator('[property="og:url"]').getAttribute("content"), site);
    const social = await page.locator('[property="og:image"]').getAttribute("content");
    assert.equal(social, await page.locator('[name="twitter:image"]').getAttribute("content"));
    assert.equal(social, site + "social.png");
    assert.deepEqual(await page.evaluate(async src => {
      const img = new Image();
      img.src = src;
      await img.decode();
      return [img.naturalWidth, img.naturalHeight];
    }, social), [1280, 640]);

    for (const tab of await page.getByRole("tab").all()) {
      await tab.click();
      const overflowing = await page.evaluate(() => [...document.querySelectorAll(
        "html, .terminal, .readout, .bars, .command, .calendar"
      )].filter(el => el.scrollWidth > el.clientWidth + 1).map(el => el.className || el.tagName));
      assert.deepEqual(overflowing, []);
    }
  });
}

test("keyboard navigation pairs each chart with its output and command", async t => {
  const page = await openManual(t, 390);
  const panel = page.getByRole("tabpanel");
  const tab = page.getByRole("tab", { selected: true });
  await tab.focus();
  for (const [command, result, visual] of [
    ["garmin health sleep --days 7", "8h45m", ".peak"],
    ["garmin health steps --days 7", "15400", ".peak"],
    ["garmin activities list --limit 3", "32.40 km", ".map"],
  ]) {
    assert.equal(await tab.evaluate(el => el === document.activeElement), true);
    assert.equal(await panel.getAttribute("id"), await tab.getAttribute("aria-controls"));
    assert.ok(await panel.locator(visual).isVisible());
    assert.ok((await panel.locator("tbody").innerText()).includes(result));
    assert.equal(await panel.locator("code").filter({ hasText: command }).count(), 1);
    assert.equal(await page.evaluate(() => document.getAnimations().length), 0);
    await page.keyboard.press("ArrowRight");
  }
  assert.equal(await panel.getAttribute("id"), "sleep");
  await page.keyboard.press("ArrowLeft");
  assert.match(await panel.innerText(), /Saved to: weekend-ride.gpx\s+Size: 386214 bytes/);
  await page.keyboard.press("Home");
  assert.equal(await panel.getAttribute("id"), "sleep");
  await page.keyboard.press("End");
  assert.equal(await panel.getAttribute("id"), "ride");
});

test("copies exact shell commands and selects text if clipboard access fails", async t => {
  const page = await openManual(t, 1280);
  await page.getByRole("tab", { name: /up to/ }).click();
  for (const command of [
    "brew install vicentereig/tap/garmin",
    "garmin auth login",
    "garmin health training-status --days 14",
    "garmin activities download 4242 --type gpx --output weekend-ride.gpx",
    "garmin sync run --activities --from 2025-06-01 --to 2025-06-30 --storage ./garmin-demo",
    "garmin sync status --storage ./garmin-demo",
  ]) {
    const button = page.getByRole("button", { name: "Copy " + command, exact: true });
    await button.press("Enter");
    assert.equal(await page.evaluate(() => window.copied), command);
    assert.equal(await button.textContent(), "Copied");
  }
  await page.evaluate(() => { navigator.clipboard.writeText = async () => { throw Error("denied"); }; });
  await page.getByRole("button", { name: "Copy garmin health summary" }).click();
  assert.equal(await page.evaluate(() => getSelection().toString()), "garmin health summary");
});

test("training marker follows the selected date and the local calendar matches sync totals", async t => {
  const page = await openManual(t, 1280, "no-preference");
  await page.getByRole("tab", { name: /moved/ }).click();
  assert.equal(await page.locator("#steps .bars i").count(), 7);
  assert.equal(await page.locator("#steps .peak i").evaluate(el => getComputedStyle(el).animationName), "rise");
  const rows = page.locator("#training tbody tr");
  assert.equal(await rows.count(), 14);
  const date = await page.evaluate(() => new Date().toLocaleDateString("sv-SE"));
  assert.equal(await rows.first().locator("td").first().innerText(), date);
  const day = page.getByRole("slider");
  for (const key of ["Home", "ArrowRight", "End"]) {
    await day.press(key);
    const i = Number(await day.inputValue());
    const [iso, , acute, chronic] = await rows.nth(13 - i).locator("td").allTextContents();
    assert.equal(await page.locator("#training output").innerText(), `${iso} · Acute ${acute} · Chronic ${chronic}`);
    assert.equal(await page.locator(".loads g").getAttribute("transform"), `translate(${36 + i * 29} 0)`);
  }
  const files = page.locator("#files");
  assert.match(await files.innerText(), /activities\/2025-W26.parquet\s+track_points\/2025-06-29.parquet/);
  await page.getByRole("button", { name: "June 4, activity" }).press("Enter");
  assert.match(await files.innerText(), /activities\/2025-W23.parquet\s+No GPS track/);
  await page.getByRole("button", { name: "June 7, activity with GPS" }).click();
  assert.match(await files.innerText(), /activities\/2025-W23.parquet\s+track_points\/2025-06-07.parquet/);
  const gps = await page.locator(".calendar .gps").count();
  assert.equal(gps, 8);
  assert.equal(gps + await page.locator(".calendar .indoor").count(), 12);
  assert.match(await page.locator("#sync .terminal").innerText(), /Activity partitions:\s+5[\s\S]*Track point partitions:\s+8[\s\S]*Completed:\s+9/);
});
