// Builds the report (.docx) from RAPPORT.md: cover page, table of contents, numbered figures, tables.
// Usage: NODE_PATH=<folder with node_modules/docx> node build_report.js RAPPORT.md out.docx
const fs = require("fs");
const path = require("path");
const {
  Document, Packer, Paragraph, TextRun, HeadingLevel, Table, TableRow, TableCell, WidthType, ShadingType,
  AlignmentType, LevelFormat, BorderStyle, Footer, Header, PageNumber, TableLayoutType, ImageRun,
  TableOfContents, PageBreak, ExternalHyperlink,
} = require("docx");

const [input, output] = process.argv.slice(2);
const base = path.dirname(path.resolve(input));
const raw = fs.readFileSync(input, "utf8").replace(/^\uFEFF/, "");

// ---------------------------------------------------------------- front matter
const fm = {};
let body = raw;
const m = /^---\n([\s\S]*?)\n---\n/.exec(raw);
if (m) {
  for (const line of m[1].split("\n")) {
    const i = line.indexOf(":");
    if (i > 0) fm[line.slice(0, i).trim()] = line.slice(i + 1).trim();
  }
  body = raw.slice(m[0].length);
}
const lines = body.split(/\r?\n/);

// ---------------------------------------------------------------- style
const FONT = "Calibri", HEAD = "Calibri";
const INK = "10232F", TEAL = "0F6E64", SOFT = "4A5866", LINE = "C9D3CE", AMBER = "B5651D";
const PAGE_W = 11906, MARGIN = 1134, CONTENT_W = PAGE_W - 2 * MARGIN;   // A4, 2 cm margins
const IMG_W = 620;                                                       // px at 96 dpi ≈ 16.4 cm

function pngSize(file) {
  const b = fs.readFileSync(file);
  return { w: b.readUInt32BE(16), h: b.readUInt32BE(20) };
}

function runs(text, base = {}) {
  text = text.replace(/\[([^\]]+)\]\([^)]+\)/g, "$1");
  const out = [];
  const re = /(\*\*[^*]+\*\*|`[^`]+`|\*[^*\s][^*]*\*|https?:\/\/[^\s)]+)/g;
  let last = 0, mm;
  while ((mm = re.exec(text))) {
    if (mm.index > last) out.push(new TextRun({ text: text.slice(last, mm.index), ...base }));
    const t = mm[0];
    if (t.startsWith("**")) out.push(new TextRun({ text: t.slice(2, -2), bold: true, ...base }));
    else if (t.startsWith("`")) out.push(new TextRun({ text: t.slice(1, -1), ...base, font: "Consolas", size: (base.size || 21) - 2, color: base.color || "0B4A44" }));
    else if (t.startsWith("http")) out.push(new ExternalHyperlink({ link: t, children: [new TextRun({ text: t, ...base, color: TEAL, underline: {} })] }));
    else out.push(new TextRun({ text: t.slice(1, -1), italics: true, ...base }));
    last = mm.index + t.length;
  }
  if (last < text.length) out.push(new TextRun({ text: text.slice(last), ...base }));
  return out;
}

const cells = (row) => row.trim().replace(/^\|/, "").replace(/\|$/, "").split("|").map((c) => c.trim());

function table(rows) {
  const header = cells(rows[0]);
  const aligns = cells(rows[1]).map((c) => (c.endsWith(":") && !c.startsWith(":") ? "right" : c.startsWith(":") && c.endsWith(":") ? "center" : "left"));
  const body = rows.slice(2).map(cells);
  const n = header.length;
  const len = Array.from({ length: n }, (_, i) =>
    Math.max(11, Math.min(60, ...[header, ...body].map((r) => (r[i] || "").replace(/[*`]/g, "").length))));
  const total = len.reduce((a, b) => a + b, 0);
  const widths = len.map((l) => Math.floor((l / total) * CONTENT_W));
  widths[n - 1] += CONTENT_W - widths.reduce((a, b) => a + b, 0);
  const border = { style: BorderStyle.SINGLE, size: 4, color: LINE };
  const borders = { top: border, bottom: border, left: border, right: border };
  const cell = (text, i, head, zebra) => new TableCell({
    width: { size: widths[i], type: WidthType.DXA }, borders,
    shading: head ? { type: ShadingType.CLEAR, color: "auto", fill: TEAL } : zebra ? { type: ShadingType.CLEAR, color: "auto", fill: "F4F6F3" } : undefined,
    margins: { top: 50, bottom: 50, left: 90, right: 90 },
    children: [new Paragraph({ spacing: { before: 0, after: 0, line: 252 },
      alignment: head ? AlignmentType.LEFT : aligns[i] === "right" ? AlignmentType.RIGHT : aligns[i] === "center" ? AlignmentType.CENTER : AlignmentType.LEFT,
      children: runs(text, { size: 18, ...(head ? { bold: true, color: "FFFFFF" } : { color: INK }) }) })],
  });
  return new Table({
    width: { size: CONTENT_W, type: WidthType.DXA }, columnWidths: widths, layout: TableLayoutType.FIXED,
    rows: [new TableRow({ tableHeader: true, cantSplit: true, children: header.map((h, i) => cell(h, i, true)) }),
      ...body.map((r, k) => new TableRow({ cantSplit: true, children: header.map((_, i) => cell(r[i] || "", i, false, k % 2 === 1)) }))],
  });
}

// ---------------------------------------------------------------- cover page
function cover() {
  const out = [];
  out.push(new Paragraph({ spacing: { before: 0, after: 1400 }, children: [
    new TextRun({ text: (fm.program || "").toUpperCase(), size: 18, bold: true, color: TEAL, characterSpacing: 40 })] }));
  out.push(new Paragraph({ spacing: { after: 160 }, children: [new TextRun({ text: "DOSSIER TECHNIQUE", size: 20, bold: true, color: AMBER, characterSpacing: 60 })] }));
  const [name, rest] = (fm.title || "").split(" — ");
  out.push(new Paragraph({ spacing: { after: 120 }, children: [new TextRun({ text: name, size: 80, bold: true, color: INK, font: HEAD })] }));
  if (rest) out.push(new Paragraph({ spacing: { after: 360 }, children: [new TextRun({ text: rest, size: 40, color: TEAL, font: HEAD })] }));
  out.push(new Paragraph({ border: { bottom: { style: BorderStyle.SINGLE, size: 12, color: TEAL, space: 1 } }, spacing: { after: 360 }, children: [] }));
  out.push(new Paragraph({ spacing: { after: 600 }, children: [new TextRun({ text: fm.subtitle || "", size: 26, color: SOFT })] }));
  const img = path.join(base, "img/diagramme-architecture.png");
  if (fs.existsSync(img)) {
    const s = pngSize(img), w = 600;
    out.push(new Paragraph({ alignment: AlignmentType.CENTER, spacing: { after: 900 }, children: [
      new ImageRun({ type: "png", data: fs.readFileSync(img), transformation: { width: w, height: Math.round((s.h / s.w) * w) },
        altText: { title: "Architecture", description: "Architecture de la plateforme", name: "cover" } })] }));
  }
  const info = [["Certification", fm.cert], ["Code source", fm.repo], ["Équipe", fm.team], ["Date", fm.date]];
  for (const [k, v] of info) {
    out.push(new Paragraph({ spacing: { after: 60 }, children: [
      new TextRun({ text: `${k}  `, size: 20, bold: true, color: TEAL }), ...runs(v || "", { size: 20, color: INK })] }));
  }
  out.push(new Paragraph({ children: [new PageBreak()] }));
  return out;
}

// ---------------------------------------------------------------- body
const children = [...cover()];
let figure = 0, chapterSeen = false;
for (let i = 0; i < lines.length; i++) {
  const l = lines[i], t = l.trim();
  if (!t || t === "---") continue;
  if (t === "[TOC]") {
    children.push(new TableOfContents("Sommaire", { hyperlink: true, headingStyleRange: "1-2" }));
    children.push(new Paragraph({ spacing: { before: 120 }, children: [new TextRun({ text: "(Si le sommaire est vide : clic droit → Mettre à jour les champs.)", italics: true, size: 16, color: SOFT })] }));
    continue;
  }
  if (t.startsWith("## ")) {
    const title = t.slice(3);
    // page breaks only where a reader expects them: contents, first chapter, annexes
    const breakBefore = chapterSeen && (/^1\. /.test(title) || title === "Annexes");
    chapterSeen = true;
    if (title === "Sommaire") {
      children.push(new Paragraph({ pageBreakBefore: true, spacing: { after: 240 }, children: [new TextRun({ text: "Sommaire", size: 36, bold: true, color: INK, font: HEAD })] }));
      continue;
    }
    children.push(new Paragraph({ heading: HeadingLevel.HEADING_1, pageBreakBefore: breakBefore, children: runs(title) }));
    continue;
  }
  if (t.startsWith("### ")) { children.push(new Paragraph({ heading: HeadingLevel.HEADING_2, children: runs(t.slice(4)) })); continue; }
  let mm;
  if ((mm = /^!\[([^\]]*)\]\(([^)]+)\)$/.exec(t))) {
    const file = path.join(base, mm[2]);
    const s = pngSize(file);
    const w = Math.min(IMG_W, Math.round(s.w / 1.5));
    const h = Math.round((s.h / s.w) * w);
    figure += 1;
    children.push(new Paragraph({ alignment: AlignmentType.CENTER, keepNext: true, spacing: { before: 160, after: 60 }, children: [
      new ImageRun({ type: "png", data: fs.readFileSync(file), transformation: { width: w, height: h },
        altText: { title: mm[1], description: mm[1], name: path.basename(file) } })] }));
    children.push(new Paragraph({ alignment: AlignmentType.CENTER, spacing: { after: 240 }, children: [
      new TextRun({ text: `Figure ${figure} — `, bold: true, size: 18, color: TEAL }), new TextRun({ text: mm[1], italics: true, size: 18, color: SOFT })] }));
    continue;
  }
  if (t.startsWith("|")) {
    const rows = [];
    while (i < lines.length && lines[i].trim().startsWith("|")) rows.push(lines[i++]);
    i--;
    children.push(table(rows));
    children.push(new Paragraph({ spacing: { before: 0, after: 160 }, children: [] }));
    continue;
  }
  if (t.startsWith("```")) {
    const code = [];
    i++;
    while (i < lines.length && !lines[i].trim().startsWith("```")) code.push(lines[i++]);
    for (const c of code) children.push(new Paragraph({ shading: { type: ShadingType.CLEAR, color: "auto", fill: "F4F6F3" }, spacing: { before: 0, after: 0 },
      indent: { left: 200 }, children: [new TextRun({ text: c || " ", font: "Consolas", size: 18, color: INK })] }));
    children.push(new Paragraph({ spacing: { after: 120 }, children: [] }));
    continue;
  }
  const cont = (text) => {
    while (i + 1 < lines.length && /^\s+\S/.test(lines[i + 1]) && !/^\s*(- |\d+\. )/.test(lines[i + 1])) text += " " + lines[++i].trim();
    return text;
  };
  if ((mm = /^(\s*)- (.*)$/.exec(l))) { children.push(new Paragraph({ numbering: { reference: "bullets", level: mm[1].length >= 2 ? 1 : 0 }, children: runs(cont(mm[2])) })); continue; }
  if ((mm = /^(\d+)\. (.*)$/.exec(t))) { children.push(new Paragraph({ numbering: { reference: "numbers", level: 0 }, children: runs(cont(mm[2])) })); continue; }
  let text = t;
  while (i + 1 < lines.length && lines[i + 1].trim() && !/^(\s*- |\d+\. |#|\||!\[|```|---|\[TOC\])/.test(lines[i + 1].trim())) text += " " + lines[++i].trim();
  children.push(new Paragraph({ alignment: AlignmentType.JUSTIFIED, children: runs(text) }));
}

const doc = new Document({
  title: fm.title, description: fm.subtitle, creator: "FitMarket",
  features: { updateFields: true },
  styles: {
    default: { document: { run: { font: FONT, size: 21, color: INK }, paragraph: { spacing: { after: 120, line: 288 } } } },
    paragraphStyles: [
      { id: "Heading1", name: "Heading 1", basedOn: "Normal", next: "Normal", quickFormat: true,
        run: { font: HEAD, size: 34, bold: true, color: INK },
        paragraph: { spacing: { before: 520, after: 240 }, keepNext: true, outlineLevel: 0,
          border: { bottom: { style: BorderStyle.SINGLE, size: 10, color: TEAL, space: 6 } } } },
      { id: "Heading2", name: "Heading 2", basedOn: "Normal", next: "Normal", quickFormat: true,
        run: { font: HEAD, size: 26, bold: true, color: TEAL },
        paragraph: { spacing: { before: 280, after: 120 }, keepNext: true, outlineLevel: 1 } },
    ],
  },
  numbering: { config: [
    { reference: "bullets", levels: [
      { level: 0, format: LevelFormat.BULLET, text: "•", alignment: AlignmentType.LEFT, style: { paragraph: { indent: { left: 500, hanging: 260 } } } },
      { level: 1, format: LevelFormat.BULLET, text: "◦", alignment: AlignmentType.LEFT, style: { paragraph: { indent: { left: 1000, hanging: 260 } } } }] },
    { reference: "numbers", levels: [
      { level: 0, format: LevelFormat.DECIMAL, text: "%1.", alignment: AlignmentType.LEFT, style: { paragraph: { indent: { left: 500, hanging: 300 } } } }] },
  ] },
  sections: [{
    properties: { titlePage: true, page: { margin: { top: MARGIN, bottom: MARGIN, left: MARGIN, right: MARGIN } } },
    headers: { default: new Header({ children: [new Paragraph({ alignment: AlignmentType.RIGHT, children: [
      new TextRun({ text: "FitMarket — Dossier technique · Bloc 1", size: 16, color: SOFT })] })] }),
      first: new Header({ children: [new Paragraph({ children: [] })] }) },
    footers: { default: new Footer({ children: [new Paragraph({ alignment: AlignmentType.CENTER, children: [
      new TextRun({ children: [PageNumber.CURRENT], size: 16, color: SOFT }), new TextRun({ text: " / ", size: 16, color: SOFT }),
      new TextRun({ children: [PageNumber.TOTAL_PAGES], size: 16, color: SOFT })] })] }),
      first: new Footer({ children: [new Paragraph({ children: [] })] }) },
    children,
  }],
});
Packer.toBuffer(doc).then((buf) => { fs.writeFileSync(output, buf); console.log("wrote", output, "·", figure, "figures"); });
