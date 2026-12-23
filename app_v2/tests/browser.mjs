import { chromium } from "playwright";
import { mkdir } from "node:fs/promises";
import assert from "node:assert/strict";
const baseURL = process.env.PREVIEW_URL ?? "http://127.0.0.1:8000";
assert.equal(
  (await (await fetch(baseURL + "/api/snapshot")).json()).demo,
  true,
  "Run against local demo only",
);
const browser = await chromium.launch({
  channel: process.env.BROWSER_CHANNEL || "chrome",
});
const errors = [];
await mkdir("screenshots", { recursive: true });
const sizes = [
  [1440, 900],
  [390, 844],
  [1366, 768],
  [1920, 1080],
  [1024, 768],
  [768, 1024],
  [375, 812],
];
const page = await browser.newPage({ baseURL, reducedMotion: "reduce" });
page.setDefaultTimeout(6000);
page.on("pageerror", (e) => errors.push(e.message));
page.on("console", (e) => {
  if (["warning", "error"].includes(e.type())) errors.push(e.text());
});
const pages = {
  overview: ".pie",
  jobs: ".job",
  skills: ".pairs",
  salaries: ".bench",
  methodology: "table",
};
try {
  for (const [name, selector] of Object.entries(pages)) {
    await page.goto(name === "overview" ? "/" : "/" + name);
    await page.locator(selector).first().waitFor();
    await page.evaluate(() => document.fonts.ready);
    for (const [width, height] of sizes) {
      await page.setViewportSize({ width, height });
      await page.waitForTimeout(350);
      const issues = await page.evaluate(() =>
        [
          document.documentElement.scrollWidth > innerWidth
            ? "Page overflow"
            : null,
          ...[
            ...document.querySelectorAll(
              "button,.truncate,article,.panel,.stat,.skill-card,.hero h1,td",
            ),
          ]
            .filter((el) => el.scrollWidth > el.clientWidth + 2)
            .map((el) => el.innerText.slice(0, 50)),
        ].filter(Boolean),
      );
      if (issues.length) errors.push({ name, width, issues });
      await page.screenshot({
        path: "screenshots/" + name + "-" + width + ".png",
        fullPage: true,
      });
    }
    console.log(name, errors);
  }
  const click = (name) =>
    page.getByRole("button", { name, exact: true }).click();
  const choose = async (name, option) => {
    await page.getByRole("combobox", { name, exact: true }).click();
    await page.getByRole("option", { name: option, exact: true }).click();
  };
  const link = (name) => page.getByRole("link", { name, exact: true }).click();
  const count = async (n) =>
    page.getByRole("heading", { name: n + " postings" }).waitFor();
  for (const width of [1440, 375]) {
    await page.setViewportSize({ width, height: 850 });
    await page.goto("/");
    await choose("Job role", "Data Engineer");
    await choose("Country", "United Kingdom");
    await click("View 50 jobs");
    await count(50);
    assert.match(page.url(), /role=data_engineer&country=GB/);
    await click("Clear all filters");
    await choose("Work mode", "Remote");
    await count(7);
    await click("More filters");
    await choose("City", "London");
    await count(2);
    await page.screenshot({ path: "screenshots/filters-" + width + ".png" });
    await click("City · London");
    await count(7);
    await click("Clear all filters");
    await page.getByRole("searchbox", { name: "Search jobs" }).fill("python");
    await count(9);
    await page.locator(".job-title").first().click();
    await page.getByRole("dialog").waitFor();
    await page.screenshot({ path: "screenshots/details-" + width + ".png" });
    await page.keyboard.press("Escape");
    await page.getByRole("dialog").waitFor({ state: "hidden" });
    const nav = async (name) => {
      if (width < 1000) await click("Open navigation");
      await link(name);
    };
    await nav("Skills");
    await choose("Skill category", "Cloud");
    await page.locator(".bars").getByText("SQL").waitFor({ state: "detached" });
    assert.equal(await page.locator(".bars a").count(), 2);
    await choose("Compare by", "By role");
    await page.getByText(/covers Data Engineer/).waitFor();
    await nav("Jobs");
    await count(9);
    await click("Clear all filters");
    await choose("Sort by", "Oldest first");
    await choose("Rows per page", "10");
    await click("Next page");
    await page.getByText("2 of 5").waitFor();
    await click("Previous page");
    await page.getByText("1 of 5").waitFor();
    await nav("Overview");
    await page
      .getByRole("combobox", { name: "Country" })
      .getByText("United Kingdom")
      .waitFor();
    await page.locator(".recharts-dot").first().hover({ force: true });
    await page
      .locator(".recharts-tooltip-wrapper")
      .first()
      .waitFor({ state: "visible" });
    await choose("Distribution", "Seniority");
    await page.locator(".pie").getByText("Lead").waitFor();
    await page.locator(".skill-card").first().click();
    await count(10);
    await page
      .getByRole("searchbox", { name: "Search jobs" })
      .fill("absent-technology");
    await page.getByText("No postings found").waitFor();
    await click("Reset search");
    await count(50);
    await nav("Salaries");
    await link("Explore disclosed salaries");
    await count(26);
    await nav("Methodology");
    await page.getByText("What data is missing?").click();
    await page.getByText("Unknown seniority").waitFor();
    await nav("Skills");
    await page
      .getByRole("combobox", { name: "Skill category" })
      .getByText("Cloud")
      .waitFor();
    await page.getByRole("combobox", { name: "Skill category" }).focus();
    await page.keyboard.press("Enter");
    await page.getByRole("listbox").waitFor();
    await page.keyboard.press("Escape");
    await page.getByRole("listbox").waitFor({ state: "hidden" });
    console.log("Interaction checks passed", width);
  }
  assert.deepEqual(errors, []);
} finally {
  await browser.close();
}
