const { chromium } = require("playwright");
const fs = require("fs");
const OUT = process.env.HOME + "/Market-work/docs/rapport/img/";
(async () => {
  const b = await chromium.launch({ executablePath: process.env.HOME + "/.cache/ms-playwright/chromium-1223/chrome-linux64/chrome" });
  const p = await (await b.newContext({ viewport: { width: 1600, height: 1200 }, deviceScaleFactor: 2 })).newPage();
  const lib = fs.readFileSync("node_modules/mermaid/dist/mermaid.min.js", "utf8");
  for (const name of ["saga", "streaming", "lac"]) {
    const def = fs.readFileSync(`diagrams/${name}.mmd`, "utf8");
    await p.setContent(`<html><body style="margin:0;background:#fff"><div id="d" style="display:inline-block;padding:24px;background:#fff"><pre class="mermaid">${def.replace(/</g, "&lt;")}</pre></div><script>${lib}</script>
      <script>mermaid.initialize({ startOnLoad: true, theme: "base", securityLevel: "loose",
        themeVariables: { fontFamily: "Arial, Helvetica, sans-serif", fontSize: "16px", primaryColor: "#FFFFFF", primaryBorderColor: "#14897C",
          primaryTextColor: "#10232F", lineColor: "#4A5866", clusterBkg: "#F4F6F3", clusterBorder: "#D5DDD8", tertiaryColor: "#F4F6F3",
          actorBkg: "#E2EFEC", actorBorder: "#0F6E64", noteBkgColor: "#FBEBD2", signalColor: "#10232F", labelBoxBkgColor: "#FBEBD2" },
        flowchart: { curve: "basis", padding: 14, nodeSpacing: 40, rankSpacing: 50, useMaxWidth: false }, sequence: { useMaxWidth: false } });</script></body></html>`);
    await p.waitForSelector("#d svg", { timeout: 15000 });
    await p.waitForTimeout(500);
    await (await p.$("#d svg")).screenshot({ path: OUT + "diagramme-" + name + ".png" });
    console.log("ok", name);
  }
  await p.setContent(fs.readFileSync("diagrams/architecture.html", "utf8"));
  await (await p.$("#fig")).screenshot({ path: OUT + "diagramme-architecture.png" }); console.log("ok architecture (html)");
  await b.close();
})();
